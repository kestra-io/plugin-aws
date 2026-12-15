package io.kestra.plugin.aws.resource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;

import com.google.common.annotations.VisibleForTesting;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.aws.shared.AbstractConnection;
import io.kestra.plugin.aws.shared.ConnectionUtils;
import io.kestra.plugin.cloudproviders.shared.CloudProvider;
import io.kestra.plugin.cloudproviders.shared.CloudResource;
import io.kestra.plugin.cloudproviders.shared.CloudResourceService;
import io.kestra.plugin.cloudproviders.shared.ResourceFetchOutput;
import io.kestra.plugin.cloudproviders.shared.ResourceFilter;
import io.kestra.plugin.cloudproviders.shared.ResourceFilterInterface;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.document.Document;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.rds.RdsClient;
import software.amazon.awssdk.services.redshift.RedshiftClient;
import software.amazon.awssdk.services.resourceexplorer2.ResourceExplorer2Client;
import software.amazon.awssdk.services.resourceexplorer2.model.AccessDeniedException;
import software.amazon.awssdk.services.resourceexplorer2.model.GetDefaultViewRequest;
import software.amazon.awssdk.services.resourceexplorer2.model.GetIndexRequest;
import software.amazon.awssdk.services.resourceexplorer2.model.IndexType;
import software.amazon.awssdk.services.resourceexplorer2.model.ListResourcesRequest;
import software.amazon.awssdk.services.resourceexplorer2.model.Resource;
import software.amazon.awssdk.services.resourceexplorer2.model.ResourceNotFoundException;
import software.amazon.awssdk.services.resourceexplorer2.model.ResourceProperty;
import software.amazon.awssdk.services.resourceexplorer2.model.SearchFilter;
import software.amazon.awssdk.services.resourceexplorer2.model.ThrottlingException;
import software.amazon.awssdk.services.resourceexplorer2.model.UnauthorizedException;
import software.amazon.awssdk.services.resourceexplorer2.model.ValidationException;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Fetch the resources of an AWS account as an inventory",
    description = """
        Lists resources with AWS Resource Explorer `ListResources` (not `Search`, which stops at 1,000 results) and writes one Ion record per resource to internal storage.

        **Prerequisites** in the queried region: an aggregator index, and a user-owned view that includes tags (views owned by Resource Explorer return no tags). \
        When one is missing the task fails with the missing prerequisite.

        **IAM**: `resource-explorer-2:GetIndex`, `resource-explorer-2:GetDefaultView`, `resource-explorer-2:GetView` and `resource-explorer-2:Search` are needed to check the prerequisites and list resources. \
        RDS and Redshift endpoints are added when `rds:DescribeDBInstances`, `rds:DescribeDBClusters` and `redshift:DescribeClusters` are allowed. \
        Without them a warning is logged and the resources are kept without endpoints. \
        `endpointOverride` applies to the Resource Explorer, RDS and Redshift clients.

        `type` keeps the Resource Explorer format `service:resource-type` (for example `ec2:instance` or `s3:bucket`). \
        `labels` are the resource tags and `region` is empty for global resources. \
        `createdAt` is not set because Resource Explorer does not return a creation time.

        Resource Explorer returns tags only, so the endpoint address, port and database name of RDS instances, RDS clusters and Redshift clusters \
        are read in bulk per region with `DescribeDBInstances`, `DescribeDBClusters` and `DescribeClusters`, and added to `properties` as `endpointAddress`, `endpointPort` and `databaseName`.

        Default resources are service-linked roles, AWS managed IAM policies, AWS managed KMS aliases and default RDS parameter and option groups. \
        The default VPC and its subnets, security group, route table, network ACL and internet gateway cannot be told apart from user-created ones without calling EC2, so they are not treated as defaults."""
)
@Plugin(
    metrics = {
        @Metric(name = "records", type = Counter.TYPE, unit = "records", description = "Number of resources written, including excluded ID-only rows.")
    },
    examples = {
        @Example(
            title = "Fetch every resource visible through the default Resource Explorer view.",
            full = true,
            code = """
                id: aws_resource_inventory
                namespace: company.team

                tasks:
                  - id: fetch
                    type: io.kestra.plugin.aws.resource.Fetch
                    region: us-east-1
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_ACCESS_KEY') }}"

                  - id: log_size
                    type: io.kestra.plugin.core.log.Log
                    message: "Fetched {{ outputs.fetch.size }} resources, complete: {{ outputs.fetch.complete }}"
                """
        ),
        @Example(
            title = "Fetch the production databases and buckets from a specific view, skipping resources tagged as test.",
            full = true,
            code = """
                id: aws_resource_inventory_filtered
                namespace: company.team

                tasks:
                  - id: fetch
                    type: io.kestra.plugin.aws.resource.Fetch
                    region: us-east-1
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_ACCESS_KEY') }}"
                    viewArn: arn:aws:resource-explorer-2:us-east-1:123456789012:view/inventory/00000000-0000-0000-0000-000000000000
                    includeTypes:
                      - rds:*
                      - s3:bucket
                    labels:
                      env: prod
                    excludeLabels:
                      purpose: test
                    maxResults: 5000
                """
        )
    }
)
public class Fetch extends AbstractConnection implements RunnableTask<ResourceFetchOutput>, ResourceFilterInterface {
    private static final int PAGE_SIZE = 500;
    private static final String DEFAULT_VIEW = "default";
    private static final String TAGS_PROPERTY = "tags";
    private static final Pattern EXACT_TYPE = Pattern.compile("^[a-z0-9-]+:[a-z0-9./_-]+$");
    private static final String GLOBAL_REGION = "global";
    private static final List<Pattern> DEFAULT_ARNS = List.of(
        Pattern.compile("^arn:[^:]+:iam::[0-9]*:role/aws-service-role/.+"),
        Pattern.compile("^arn:[^:]+:iam::aws:policy/.+"),
        Pattern.compile("^arn:[^:]+:kms:[^:]+:[0-9]*:alias/aws/.+"),
        Pattern.compile("^arn:[^:]+:rds:[^:]+:[0-9]*:(pg|cluster-pg|og):default[.:].+")
    );

    @Schema(
        title = "Resource Explorer view ARN",
        description = """
            A user-owned view of the queried region that includes tags. When empty, the default view of the region is used."""
    )
    @PluginProperty(group = "source")
    private Property<String> viewArn;

    private Property<List<String>> includeTypes;

    private Property<List<String>> excludeTypes;

    private Property<Boolean> includeDefaults;

    private Property<Map<String, String>> labels;

    private Property<Map<String, String>> excludeLabels;

    private Property<Integer> maxResults;

    @Override
    public ResourceFetchOutput run(RunContext runContext) throws Exception {
        var filter = ResourceFilter.of(runContext, this);
        var rRegion = runContext.render(region).as(String.class).orElse(null);
        var rViewArn = runContext.render(viewArn).as(String.class).filter(StringUtils::isNotBlank).orElse(null);

        var rConfig = awsClientConfig(runContext);

        try (
            var client = resourceExplorerClient(rConfig);
            var endpoints = new DatabaseEndpoints(
                runContext.logger(),
                resourceRegion -> rdsClient(rConfig, resourceRegion),
                resourceRegion -> redshiftClient(rConfig, resourceRegion)
            )
        ) {
            var resources = Flux.defer(() ->
            {
                checkPrerequisites(client, rRegion, rViewArn);
                return Flux.concat(serverSideQueries(filter).stream().map(query -> listResources(client, rViewArn, query)).toList());
            })
                .onErrorMap(SdkException.class, e -> toScopeError(e, rViewArn))
                .map(Fetch::toCloudResource)
                .map(resource -> filter.matchesType(resource.getType()) ? endpoints.enrich(resource) : resource);

            return CloudResourceService.write(
                runContext,
                filter,
                Fetch::isDefault,
                List.of(new CloudResourceService.Scope(rViewArn == null ? DEFAULT_VIEW : rViewArn, resources))
            );
        }
    }

    private static void checkPrerequisites(ResourceExplorer2Client client, String rRegion, String rViewArn) {
        var index = client.getIndex(GetIndexRequest.builder().build());
        if (index.type() != IndexType.AGGREGATOR) {
            throw new IllegalStateException(
                "The Resource Explorer index of %s is %s, so it only sees its own region. Promote it to an aggregator index in this region."
                    .formatted(rRegion == null ? "the queried region" : "region '%s'".formatted(rRegion), index.typeAsString())
            );
        }

        var resolvedViewArn = rViewArn != null ? rViewArn : client.getDefaultView(GetDefaultViewRequest.builder().build()).viewArn();
        if (resolvedViewArn == null) {
            throw new IllegalStateException(
                "The queried region has no default Resource Explorer view. Create a user-owned view that includes tags and make it the default one, or set viewArn."
            );
        }

        var view = client.getView(request -> request.viewArn(resolvedViewArn)).view();
        if (!view.hasIncludedProperties() || view.includedProperties().stream().noneMatch(property -> TAGS_PROPERTY.equalsIgnoreCase(property.name()))) {
            throw new IllegalStateException(
                "The Resource Explorer view '%s' does not include tags, so labels and excludeLabels cannot work. Add the tags property to the view or use another view."
                    .formatted(resolvedViewArn)
            );
        }
    }

    // Only exact types that pass a strict character check are pushed to Resource Explorer, one query each, so no input can alter the query.
    // Globs and anything else are matched by the filter.
    private static List<String> serverSideQueries(ResourceFilter filter) {
        var types = filter.includeTypes().stream().map(type -> type.toLowerCase(Locale.ROOT)).toList();
        if (types.isEmpty() || !types.stream().allMatch(type -> EXACT_TYPE.matcher(type).matches())) {
            return List.of("");
        }
        return types.stream().map("resourcetype:%s"::formatted).distinct().toList();
    }

    // Pages are fetched on demand, so maxResults stops the paging.
    private static Flux<Resource> listResources(ResourceExplorer2Client client, String rViewArn, String query) {
        var request = ListResourcesRequest.builder().maxResults(PAGE_SIZE);
        if (rViewArn != null) {
            request.viewArn(rViewArn);
        }
        if (!query.isEmpty()) {
            request.filters(SearchFilter.builder().filterString(query).build());
        }
        return Flux.fromIterable(client.listResourcesPaginator(request.build()).resources());
    }

    private static IllegalStateException toScopeError(SdkException e, String rViewArn) {
        var view = rViewArn == null ? "the default view" : "the view '%s'".formatted(rViewArn);
        if (e instanceof UnauthorizedException) {
            return new IllegalStateException(
                "Resource Explorer cannot use %s in the queried region. Create an aggregator index and a user-owned view in this region, make the view the default one or set viewArn, and allow the credentials to use it."
                    .formatted(view),
                e
            );
        }
        if (e instanceof ResourceNotFoundException) {
            return new IllegalStateException(
                "Resource Explorer did not find %s. Check that viewArn is a view of the queried region, and that this region has an aggregator index.".formatted(view), e
            );
        }
        if (e instanceof AccessDeniedException) {
            return new IllegalStateException(
                "Access to Resource Explorer was denied. Allow the IAM actions resource-explorer-2:GetIndex, resource-explorer-2:GetDefaultView, resource-explorer-2:GetView and resource-explorer-2:Search for the credentials.",
                e
            );
        }
        if (e instanceof ValidationException) {
            return new IllegalStateException(
                "Resource Explorer rejected the request for %s. Check viewArn and the type filters. Details: %s".formatted(view, e.getMessage()), e
            );
        }
        if (e instanceof ThrottlingException) {
            return new IllegalStateException(
                "Resource Explorer is still throttling the credentials after the SDK retries. Retry later, or narrow includeTypes. Details: %s".formatted(e.getMessage()), e
            );
        }
        // An unknown, deleted or expired access key, or a bad signature, is a plain 403 service error, not AccessDeniedException.
        if (e instanceof AwsServiceException serviceError && serviceError.statusCode() == 403) {
            return new IllegalStateException(
                "AWS rejected the credentials. Check accessKeyId, secretKeyId and sessionToken, or the role and environment credentials. Details: %s".formatted(e.getMessage()), e
            );
        }
        if (e instanceof SdkClientException) {
            return new IllegalStateException(
                "The AWS request for %s could not be sent. Check region, endpointOverride, network access and that credentials are configured. Details: %s".formatted(view, e.getMessage()), e
            );
        }
        return new IllegalStateException("Resource Explorer failed for %s. Details: %s".formatted(view, e.getMessage()), e);
    }

    private static CloudResource toCloudResource(Resource resource) {
        var properties = new LinkedHashMap<String, Object>();
        var labels = new LinkedHashMap<String, String>();
        if (resource.hasProperties()) {
            for (ResourceProperty property : resource.properties()) {
                var data = toJava(property.data());
                if (TAGS_PROPERTY.equalsIgnoreCase(property.name())) {
                    collectTags(data, labels);
                } else {
                    properties.put(property.name(), data);
                }
            }
        }

        return CloudResource.builder()
            .provider(CloudProvider.AWS)
            .id(resource.arn())
            .type(resource.resourceType())
            .name(labels.getOrDefault("Name", nameFromArn(resource.arn())))
            .account(resource.owningAccountId())
            .region(GLOBAL_REGION.equals(resource.region()) ? null : resource.region())
            .labels(labels)
            .properties(properties)
            .build();
    }

    private static void collectTags(Object data, Map<String, String> labels) {
        if (!(data instanceof List<?> tags)) {
            return;
        }
        for (var tag : tags) {
            if (tag instanceof Map<?, ?> entry && entry.get("Key") != null && entry.get("Value") != null) {
                labels.put(entry.get("Key").toString(), entry.get("Value").toString());
            }
        }
    }

    private static String nameFromArn(String arn) {
        if (arn == null) {
            return null;
        }
        var lastSeparator = Math.max(arn.lastIndexOf('/'), arn.lastIndexOf(':'));
        return arn.substring(lastSeparator + 1);
    }

    private static Object toJava(Document document) {
        if (document == null || document.isNull()) {
            return null;
        }
        if (document.isString()) {
            return document.asString();
        }
        if (document.isBoolean()) {
            return document.asBoolean();
        }
        if (document.isNumber()) {
            var number = document.asNumber().bigDecimalValue();
            if (number.stripTrailingZeros().scale() <= 0) {
                return number.longValue();
            }
            return number.doubleValue();
        }
        if (document.isList()) {
            return document.asList().stream().map(Fetch::toJava).toList();
        }
        var map = new LinkedHashMap<String, Object>();
        document.asMap().forEach((key, value) -> map.put(key, toJava(value)));
        return map;
    }

    // Resource Explorer returns little more than tags, so only rules that hold on the ARN alone are listed.
    private static boolean isDefault(CloudResource resource) {
        var id = resource.getId();
        return id != null && DEFAULT_ARNS.stream().anyMatch(pattern -> pattern.matcher(id).matches());
    }

    @VisibleForTesting
    ResourceExplorer2Client resourceExplorerClient(AwsClientConfig rConfig) throws IllegalVariableEvaluationException {
        return adaptiveRetries(ConnectionUtils.configureSyncClient(rConfig, ResourceExplorer2Client.builder())).build();
    }

    @VisibleForTesting
    RdsClient rdsClient(AwsClientConfig rConfig, String region) throws IllegalVariableEvaluationException {
        return adaptiveRetries(ConnectionUtils.configureSyncClient(rConfig, RdsClient.builder()).region(Region.of(region))).build();
    }

    @VisibleForTesting
    RedshiftClient redshiftClient(AwsClientConfig rConfig, String region) throws IllegalVariableEvaluationException {
        return adaptiveRetries(ConnectionUtils.configureSyncClient(rConfig, RedshiftClient.builder()).region(Region.of(region))).build();
    }

    // Large accounts hit the ListResources and Describe rate limits, which the adaptive strategy backs off from.
    private static <B extends AwsClientBuilder<B, ?>> B adaptiveRetries(B builder) {
        return builder.overrideConfiguration(config -> config.retryStrategy(AwsRetryStrategy.adaptiveRetryStrategy()));
    }
}
