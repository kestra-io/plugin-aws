package io.kestra.plugin.aws.resource;

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.cloudproviders.shared.CloudResource;
import io.kestra.plugin.cloudproviders.shared.ResourceFetchOutput;

import jakarta.inject.Inject;
import software.amazon.awssdk.core.document.Document;
import software.amazon.awssdk.services.rds.RdsClient;
import software.amazon.awssdk.services.rds.model.DBCluster;
import software.amazon.awssdk.services.rds.model.DBInstance;
import software.amazon.awssdk.services.rds.model.DescribeDbClustersRequest;
import software.amazon.awssdk.services.rds.model.DescribeDbClustersResponse;
import software.amazon.awssdk.services.rds.model.DescribeDbInstancesRequest;
import software.amazon.awssdk.services.rds.model.DescribeDbInstancesResponse;
import software.amazon.awssdk.services.rds.model.Endpoint;
import software.amazon.awssdk.services.rds.model.RdsException;
import software.amazon.awssdk.services.redshift.RedshiftClient;
import software.amazon.awssdk.services.redshift.model.Cluster;
import software.amazon.awssdk.services.redshift.model.DescribeClustersRequest;
import software.amazon.awssdk.services.redshift.model.DescribeClustersResponse;
import software.amazon.awssdk.services.resourceexplorer2.ResourceExplorer2Client;
import software.amazon.awssdk.services.resourceexplorer2.model.GetDefaultViewRequest;
import software.amazon.awssdk.services.resourceexplorer2.model.GetDefaultViewResponse;
import software.amazon.awssdk.services.resourceexplorer2.model.GetIndexRequest;
import software.amazon.awssdk.services.resourceexplorer2.model.GetIndexResponse;
import software.amazon.awssdk.services.resourceexplorer2.model.GetViewResponse;
import software.amazon.awssdk.services.resourceexplorer2.model.IncludedProperty;
import software.amazon.awssdk.services.resourceexplorer2.model.IndexType;
import software.amazon.awssdk.services.resourceexplorer2.model.ListResourcesRequest;
import software.amazon.awssdk.services.resourceexplorer2.model.ListResourcesResponse;
import software.amazon.awssdk.services.resourceexplorer2.model.Resource;
import software.amazon.awssdk.services.resourceexplorer2.model.ResourceExplorer2Exception;
import software.amazon.awssdk.services.resourceexplorer2.model.ResourceNotFoundException;
import software.amazon.awssdk.services.resourceexplorer2.model.ResourceProperty;
import software.amazon.awssdk.services.resourceexplorer2.model.UnauthorizedException;
import software.amazon.awssdk.services.resourceexplorer2.model.View;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

@KestraTest
class FetchTest {
    private static final String VIEW_ARN = "arn:aws:resource-explorer-2:eu-west-1:123456789012:view/inventory/1";
    private static final String BUCKET_ARN = "arn:aws:s3:::my-bucket";
    private static final String INSTANCE_ARN = "arn:aws:ec2:eu-west-1:123456789012:instance/i-1";
    private static final String SLR_ARN = "arn:aws:iam::123456789012:role/aws-service-role/ecs.amazonaws.com/AWSServiceRoleForECS";
    private static final String DB_ARN = "arn:aws:rds:eu-west-1:123456789012:db:orders";
    private static final String CLUSTER_ARN = "arn:aws:rds:eu-west-1:123456789012:cluster:orders-aurora";

    @Inject
    private RunContextFactory runContextFactory;

    private static Resource resource(String arn, String type, String region, Document tags) {
        var builder = Resource.builder()
            .arn(arn)
            .resourceType(type)
            .service(type.substring(0, type.indexOf(':')))
            .owningAccountId("123456789012")
            .region(region);
        if (tags != null) {
            builder.properties(ResourceProperty.builder().name("tags").data(tags).build());
        }
        return builder.build();
    }

    private static Document tags(String key, String value) {
        return Document.fromList(List.of(Document.fromMap(Map.of("Key", Document.fromString(key), "Value", Document.fromString(value)))));
    }

    private static ListResourcesResponse page(String nextToken, Resource... resources) {
        return ListResourcesResponse.builder().resources(resources).nextToken(nextToken).build();
    }

    private static ResourceExplorer2Client newExplorer() {
        var explorer = mock(ResourceExplorer2Client.class, withSettings().defaultAnswer(CALLS_REAL_METHODS));
        doReturn(GetIndexResponse.builder().type(IndexType.AGGREGATOR).build()).when(explorer).getIndex(any(GetIndexRequest.class));
        doReturn(GetDefaultViewResponse.builder().viewArn(VIEW_ARN).build()).when(explorer).getDefaultView(any(GetDefaultViewRequest.class));
        doReturn(GetViewResponse.builder().view(View.builder().viewArn(VIEW_ARN).includedProperties(IncludedProperty.builder().name("tags").build()).build()).build())
            .when(explorer).getView(any(Consumer.class));
        return explorer;
    }

    private static ResourceExplorer2Client explorerReturning(ListResourcesResponse first, ListResourcesResponse... rest) {
        var explorer = newExplorer();
        var stubber = doReturn(first);
        for (var page : rest) {
            stubber = stubber.doReturn(page);
        }
        stubber.when(explorer).listResources(any(ListResourcesRequest.class));
        return explorer;
    }

    private static Fetch.FetchBuilder<?, ?> task() {
        return Fetch.builder()
            .id("fetch_%s".formatted(IdUtils.create()))
            .type(Fetch.class.getName())
            .region(Property.ofValue("eu-west-1"))
            .accessKeyId(Property.ofValue("test-key"))
            .secretKeyId(Property.ofValue("test-secret"));
    }

    private static Fetch spyWith(Fetch task, ResourceExplorer2Client explorer, RdsClient rds, RedshiftClient redshift) throws Exception {
        var spy = spy(task);
        doReturn(explorer).when(spy).resourceExplorerClient(any());
        doReturn(rds).when(spy).rdsClient(any(), any());
        doReturn(redshift).when(spy).redshiftClient(any(), any());
        return spy;
    }

    private List<CloudResource> read(RunContext runContext, ResourceFetchOutput output) throws Exception {
        try (var input = runContext.storage().getFile(output.getUri())) {
            return FileSerde.readAll(input, CloudResource.class).collectList().block();
        }
    }

    @Test
    void mapsResourceExplorerFieldsAndKeepsTypeFormat() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        var bucket = Resource.builder()
            .arn(BUCKET_ARN).resourceType("s3:bucket").service("s3").owningAccountId("123456789012").region("global")
            .properties(
                ResourceProperty.builder().name("tags").data(tags("env", "prod")).build(),
                ResourceProperty.builder().name("versioning").data(Document.fromMap(Map.of("enabled", Document.fromBoolean(true), "days", Document.fromNumber(7)))).build()
            )
            .build();
        doReturn(page(null, bucket)).when(explorer).listResources(any(ListResourcesRequest.class));

        var output = spyWith(task().build(), explorer, null, null).run(runContext);

        var resources = read(runContext, output);
        assertThat(resources, hasSize(1));
        var mapped = resources.getFirst();
        assertThat(mapped.getId(), is(BUCKET_ARN));
        assertThat(mapped.getType(), is("s3:bucket"));
        assertThat(mapped.getName(), is("my-bucket"));
        assertThat(mapped.getAccount(), is("123456789012"));
        assertThat(mapped.getRegion(), is(nullValue()));
        assertThat(mapped.getLabels(), is(Map.of("env", "prod")));
        assertThat(mapped.getCreatedAt(), is(nullValue()));
        assertThat(mapped.getProperties().get("versioning"), is(Map.of("enabled", true, "days", 7)));
        assertThat(output.getScopes().getFirst().getScope(), is("default"));
        assertThat(output.getComplete(), is(true));
    }

    @Test
    void followsPagination() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        doReturn(page("t1", resource(BUCKET_ARN, "s3:bucket", "global", null)))
            .doReturn(page(null, resource(INSTANCE_ARN, "ec2:instance", "eu-west-1", null)))
            .when(explorer).listResources(any(ListResourcesRequest.class));

        var output = spyWith(task().build(), explorer, null, null).run(runContext);

        assertThat(output.getSize(), is(2L));
        verify(explorer).listResources(argThat((ListResourcesRequest request) -> "t1".equals(request.nextToken())));
    }

    @Test
    void maxResultsStopsPaging() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        doReturn(page("t1", resource(BUCKET_ARN, "s3:bucket", "global", null)))
            .doReturn(page("t2", resource(INSTANCE_ARN, "ec2:instance", "eu-west-1", null)))
            .doReturn(page(null, resource(DB_ARN, "rds:db", "eu-west-1", null)))
            .when(explorer).listResources(any(ListResourcesRequest.class));

        var output = spyWith(task().maxResults(Property.ofValue(1)).build(), explorer, null, null).run(runContext);

        assertThat(output.getSize(), is(1L));
        assertThat(output.getTruncated(), is(true));
        assertThat(output.getComplete(), is(false));
        verify(explorer, atMost(2)).listResources(any(ListResourcesRequest.class));
    }

    @Test
    void exactTypesAreFilteredServerSideAndGlobsAreNot() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = explorerReturning(page(null));

        spyWith(task().includeTypes(Property.ofValue(List.of("EC2:Instance", "s3:bucket"))).build(), explorer, null, null).run(runContext);
        verify(explorer).listResources(argThat((ListResourcesRequest request) -> request.filters() != null && "resourcetype:ec2:instance".equals(request.filters().filterString())));
        verify(explorer).listResources(argThat((ListResourcesRequest request) -> request.filters() != null && "resourcetype:s3:bucket".equals(request.filters().filterString())));

        var globExplorer = explorerReturning(page(null));
        spyWith(task().includeTypes(Property.ofValue(List.of("rds:*"))).build(), globExplorer, null, null).run(runContext);
        verify(globExplorer).listResources(argThat((ListResourcesRequest request) -> request.filters() == null));

        var injectedExplorer = explorerReturning(page(null));
        spyWith(task().includeTypes(Property.ofValue(List.of("s3:bucket region:us-east-1"))).build(), injectedExplorer, null, null).run(runContext);
        verify(injectedExplorer).listResources(argThat((ListResourcesRequest request) -> request.filters() == null));
    }

    @Test
    void defaultResourcesAreIdOnlyRowsUnlessIncluded() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        doReturn(page(null, resource(SLR_ARN, "iam:role", "global", null), resource(BUCKET_ARN, "s3:bucket", "global", null)))
            .when(explorer).listResources(any(ListResourcesRequest.class));

        var excluded = read(runContext, spyWith(task().build(), explorer, null, null).run(runContext));
        assertThat(excluded.stream().filter(CloudResource::isExcluded).map(CloudResource::getId).toList(), is(List.of(SLR_ARN)));
        assertThat(excluded.stream().filter(resource -> !resource.isExcluded()).map(CloudResource::getId).toList(), is(List.of(BUCKET_ARN)));

        var included = read(runContext, spyWith(task().includeDefaults(Property.ofValue(true)).build(), explorer, null, null).run(runContext));
        assertThat(included.stream().noneMatch(CloudResource::isExcluded), is(true));
    }

    @Test
    void addsRdsAndRedshiftEndpointsJoinedByArnWithOneListingPerRegion() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        var otherDb = "arn:aws:rds:eu-west-1:123456789012:db:other";
        var redshiftArn = "arn:aws:redshift:eu-west-1:123456789012:cluster:warehouse";
        doReturn(
            page(
                null,
                resource(DB_ARN, "rds:db", "eu-west-1", null),
                resource(otherDb, "rds:db", "eu-west-1", null),
                resource(CLUSTER_ARN, "rds:cluster", "eu-west-1", null),
                resource(redshiftArn, "redshift:cluster", "eu-west-1", null),
                resource(BUCKET_ARN, "s3:bucket", "global", null)
            )
        ).when(explorer).listResources(any(ListResourcesRequest.class));

        var rds = mock(RdsClient.class, withSettings().defaultAnswer(CALLS_REAL_METHODS));
        doReturn(
            DescribeDbInstancesResponse.builder().dbInstances(
                DBInstance.builder().dbInstanceArn(DB_ARN).dbName("orders")
                    .endpoint(Endpoint.builder().address("orders.example.rds.amazonaws.com").port(5432).build()).build(),
                DBInstance.builder().dbInstanceArn(otherDb).build()
            ).build()
        ).when(rds).describeDBInstances(any(DescribeDbInstancesRequest.class));
        doReturn(
            DescribeDbClustersResponse.builder().dbClusters(
                DBCluster.builder().dbClusterArn(CLUSTER_ARN).endpoint("orders-aurora.cluster.example").port(3306).databaseName("orders").build()
            ).build()
        ).when(rds).describeDBClusters(any(DescribeDbClustersRequest.class));
        var redshift = mock(RedshiftClient.class, withSettings().defaultAnswer(CALLS_REAL_METHODS));
        doReturn(
            DescribeClustersResponse.builder().clusters(
                Cluster.builder().clusterIdentifier("warehouse").clusterNamespaceArn("arn:aws:redshift:eu-west-1:123456789012:namespace:uuid").dbName("dev")
                    .endpoint(software.amazon.awssdk.services.redshift.model.Endpoint.builder().address("warehouse.example.redshift.amazonaws.com").port(5439).build()).build()
            ).build()
        ).when(redshift).describeClusters(any(DescribeClustersRequest.class));

        var output = spyWith(task().build(), explorer, rds, redshift).run(runContext);

        var byId = read(runContext, output).stream().collect(Collectors.toMap(CloudResource::getId, resource -> resource));
        assertThat(byId.get(DB_ARN).getProperties(), is(Map.of("endpointAddress", "orders.example.rds.amazonaws.com", "endpointPort", 5432, "databaseName", "orders")));
        assertThat(byId.get(otherDb).getProperties(), is(anEmptyMap()));
        assertThat(byId.get(CLUSTER_ARN).getProperties(), is(Map.of("endpointAddress", "orders-aurora.cluster.example", "endpointPort", 3306, "databaseName", "orders")));
        assertThat(byId.get(redshiftArn).getProperties(), is(Map.of("endpointAddress", "warehouse.example.redshift.amazonaws.com", "endpointPort", 5439, "databaseName", "dev")));
        verify(rds, times(1)).describeDBInstances(any(DescribeDbInstancesRequest.class));
        verify(rds, times(1)).describeDBClusters(any(DescribeDbClustersRequest.class));
        verify(redshift, times(1)).describeClusters(any(DescribeClustersRequest.class));
    }

    @Test
    void doesNotCallRdsOrRedshiftWithoutDatabases() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = explorerReturning(page(null, resource(BUCKET_ARN, "s3:bucket", "global", null)));

        var spy = spyWith(task().build(), explorer, null, null);
        spy.run(runContext);

        verify(spy, never()).rdsClient(any(), any());
        verify(spy, never()).redshiftClient(any(), any());
    }

    @Test
    void enrichmentFailureKeepsTheResource() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = explorerReturning(page(null, resource(DB_ARN, "rds:db", "eu-west-1", tags("env", "prod"))));
        var rds = mock(RdsClient.class, withSettings().defaultAnswer(CALLS_REAL_METHODS));
        doThrow(RdsException.builder().message("AccessDenied").build())
            .when(rds).describeDBInstances(any(DescribeDbInstancesRequest.class));

        var output = spyWith(task().build(), explorer, rds, null).run(runContext);

        assertThat(output.getComplete(), is(true));
        var resources = read(runContext, output);
        assertThat(resources, hasSize(1));
        assertThat(resources.getFirst().getProperties(), not(hasKey("endpointAddress")));
        assertThat(resources.getFirst().getLabels(), is(Map.of("env", "prod")));
    }

    @Test
    void unauthorizedViewFailsWithActionableMessage() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        doThrow(UnauthorizedException.builder().message("401").build()).when(explorer).listResources(any(ListResourcesRequest.class));

        var error = assertThrows(IllegalStateException.class, () -> spyWith(task().build(), explorer, null, null).run(runContext));
        assertThat(error.getMessage(), allOf(containsString("the default view"), containsString("aggregator index")));
    }

    @Test
    void unknownViewFailsWithActionableMessage() throws Exception {
        var runContext = runContextFactory.of();
        var viewArn = "arn:aws:resource-explorer-2:eu-west-1:123456789012:view/x/1";
        var explorer = newExplorer();
        doThrow(ResourceNotFoundException.builder().message("404").build()).when(explorer).getView(any(Consumer.class));

        var error = assertThrows(
            IllegalStateException.class,
            () -> spyWith(task().viewArn(Property.ofValue(viewArn)).build(), explorer, null, null).run(runContext)
        );
        assertThat(error.getMessage(), allOf(containsString("view/x/1"), containsString("aggregator index")));
    }

    @Test
    void localIndexFailsWithActionableMessage() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        doReturn(GetIndexResponse.builder().type(IndexType.LOCAL).build()).when(explorer).getIndex(any(GetIndexRequest.class));

        var error = assertThrows(IllegalStateException.class, () -> spyWith(task().build(), explorer, null, null).run(runContext));
        assertThat(error.getMessage(), allOf(containsString("region 'eu-west-1'"), containsString("aggregator index")));
        verify(explorer, never()).listResources(any(ListResourcesRequest.class));
    }

    @Test
    void missingDefaultViewFailsWithActionableMessage() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        doReturn(GetDefaultViewResponse.builder().build()).when(explorer).getDefaultView(any(GetDefaultViewRequest.class));

        var error = assertThrows(IllegalStateException.class, () -> spyWith(task().build(), explorer, null, null).run(runContext));
        assertThat(error.getMessage(), allOf(containsString("no default"), containsString("viewArn")));
        verify(explorer, never()).listResources(any(ListResourcesRequest.class));
    }

    @Test
    void viewWithoutTagsFailsWithActionableMessage() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        doReturn(GetViewResponse.builder().view(View.builder().viewArn(VIEW_ARN).build()).build()).when(explorer).getView(any(Consumer.class));

        var error = assertThrows(IllegalStateException.class, () -> spyWith(task().build(), explorer, null, null).run(runContext));
        assertThat(error.getMessage(), allOf(containsString(VIEW_ARN), containsString("does not include tags")));
        verify(explorer, never()).listResources(any(ListResourcesRequest.class));
    }

    @Test
    void rejectedCredentialsFailWithActionableMessage() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        doThrow(ResourceExplorer2Exception.builder().statusCode(403).message("The security token included in the request is invalid.").build())
            .when(explorer).getIndex(any(GetIndexRequest.class));

        var error = assertThrows(IllegalStateException.class, () -> spyWith(task().build(), explorer, null, null).run(runContext));
        assertThat(error.getMessage(), allOf(containsString("AWS rejected the credentials."), containsString("security token included in the request is invalid")));
    }

    @Test
    void unexpectedServiceErrorFailsWithPlainMessage() throws Exception {
        var runContext = runContextFactory.of();
        var explorer = newExplorer();
        doThrow(ResourceExplorer2Exception.builder().statusCode(500).message("Internal failure").build()).when(explorer).listResources(any(ListResourcesRequest.class));

        var error = assertThrows(IllegalStateException.class, () -> spyWith(task().build(), explorer, null, null).run(runContext));
        assertThat(error.getMessage(), is("Resource Explorer failed for the default view. Details: Internal failure"));
    }
}
