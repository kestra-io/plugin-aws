package io.kestra.plugin.aws.resource;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.aws.AbstractFlociTest;
import io.kestra.plugin.cloudproviders.shared.CloudResource;

import jakarta.inject.Inject;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.rds.RdsClient;
import software.amazon.awssdk.services.resourceexplorer2.ResourceExplorer2Client;
import software.amazon.awssdk.services.resourceexplorer2.model.IndexType;
import software.amazon.awssdk.services.s3.S3Client;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

class FetchIntegrationTest extends AbstractFlociTest {
    private static final String BUCKET = "fetch-it-%s".formatted(IdUtils.create().toLowerCase());
    private static final String DB = "fetch-it-%s".formatted(IdUtils.create().toLowerCase());

    @Inject
    private RunContextFactory runContextFactory;

    @BeforeAll
    static void createResources() {
        var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY));
        var endpoint = URI.create(endpointUrl());
        var region = Region.of(REGION);

        try (
            var explorer = ResourceExplorer2Client.builder().endpointOverride(endpoint).region(region).credentialsProvider(credentials).build();
            var s3 = S3Client.builder().endpointOverride(endpoint).region(region).credentialsProvider(credentials).forcePathStyle(true).build();
            // Floci starts a database container for the instance: a retry of the slow create would fail with DBInstanceAlreadyExists.
            var rds = RdsClient.builder()
                .endpointOverride(endpoint)
                .region(region)
                .credentialsProvider(credentials)
                .httpClientBuilder(ApacheHttpClient.builder().socketTimeout(Duration.ofMinutes(3)))
                .overrideConfiguration(config -> config.retryStrategy(AwsRetryStrategy.doNotRetry()))
                .build()
        ) {
            // Floci creates a local index in its default region at startup.
            var index = explorer.getIndex(request ->
            {
            });
            if (index.type() != IndexType.AGGREGATOR) {
                explorer.updateIndexType(request -> request.arn(index.arn()).type(IndexType.AGGREGATOR));
            }
            var viewArn = explorer.createView(request -> request.viewName(BUCKET).includedProperties(property -> property.name("tags"))).view().viewArn();
            explorer.associateDefaultView(request -> request.viewArn(viewArn));

            s3.createBucket(request -> request.bucket(BUCKET));
            s3.putBucketTagging(request -> request.bucket(BUCKET).tagging(tagging -> tagging.tagSet(tag -> tag.key("team").value("data"))));
            rds.createDBInstance(
                request -> request.dbInstanceIdentifier(DB)
                    .engine("postgres")
                    .dbInstanceClass("db.t3.micro")
                    .masterUsername("kestra")
                    .masterUserPassword("k3stra-passw0rd")
                    .allocatedStorage(20)
            );
        }
    }

    @Test
    void fetchesTaggedBucketAndRdsEndpointThroughEndpointOverride() throws Exception {
        var runContext = runContextFactory.of();
        var task = Fetch.builder()
            .id("fetch_%s".formatted(IdUtils.create()))
            .type(Fetch.class.getName())
            .region(Property.ofValue(REGION))
            .accessKeyId(Property.ofValue(ACCESS_KEY))
            .secretKeyId(Property.ofValue(SECRET_KEY))
            .endpointOverride(Property.ofValue(endpointUrl()))
            .includeTypes(Property.ofValue(List.of("s3:bucket", "rds:db")))
            .build();

        var output = task.run(runContext);

        assertThat(output.getComplete(), is(true));
        List<CloudResource> records;
        try (var input = runContext.storage().getFile(output.getUri())) {
            records = FileSerde.readAll(input, CloudResource.class).collectList().block();
        }
        Map<String, CloudResource> byName = records.stream().collect(Collectors.toMap(CloudResource::getName, Function.identity(), (first, second) -> first));
        assertThat(byName.get(BUCKET).getType(), is("s3:bucket"));
        assertThat(byName.get(BUCKET).getLabels(), is(Map.of("team", "data")));
        assertThat(byName.get(DB).getType(), is("rds:db"));
        assertThat(byName.get(DB).getProperties(), hasKey("endpointAddress"));
        assertThat(records.stream().map(CloudResource::getType).distinct().toList(), everyItem(is(oneOf("s3:bucket", "rds:db"))));
    }
}
