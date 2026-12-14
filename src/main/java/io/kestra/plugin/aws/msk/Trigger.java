package io.kestra.plugin.aws.msk;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.google.common.annotations.VisibleForTesting;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.AbstractTrigger;
import io.kestra.core.models.triggers.PollingTriggerInterface;
import io.kestra.core.models.triggers.TriggerContext;
import io.kestra.core.models.triggers.TriggerOutput;
import io.kestra.core.models.triggers.TriggerService;
import io.kestra.core.runners.RunContext;
import io.kestra.core.storages.kv.KVMetadata;
import io.kestra.core.storages.kv.KVValueAndMetadata;
import io.kestra.plugin.aws.shared.AbstractConnectionInterface;
import io.kestra.plugin.aws.shared.ConnectionUtils;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import software.amazon.awssdk.services.kafka.KafkaClient;
import software.amazon.awssdk.services.kafka.model.ClusterState;
import software.amazon.awssdk.services.kafka.model.DescribeClusterRequest;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger a flow when an MSK cluster reaches a target state",
    description = """
        Polls the state of an MSK cluster at a fixed interval and fires once when the cluster
        reaches the configured `targetState`. Subsequent polls are deduplicated via persisted state
        so the trigger does not re-fire while the cluster remains in that state.
        Exposes `{{ trigger.clusterArn }}` and `{{ trigger.clusterState }}` to downstream tasks.
        Note: the minimum recommended poll interval is PT30S.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Trigger a flow when an MSK cluster becomes ACTIVE.",
            full = true,
            code = """
                id: on_msk_cluster_active
                namespace: company.team

                triggers:
                  - id: cluster_ready
                    type: io.kestra.plugin.aws.msk.Trigger
                    region: "{{ secret('AWS_REGION') }}"
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_ACCESS_KEY') }}"
                    clusterArn: "{{ secret('MSK_CLUSTER_ARN') }}"
                    targetState: ACTIVE
                    interval: PT1M

                tasks:
                  - id: notify
                    type: io.kestra.plugin.core.log.Log
                    message: "MSK cluster {{ trigger.clusterArn }} is now {{ trigger.clusterState }}"
                """
        )
    }
)
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Trigger.Output>, AbstractConnectionInterface {

    private static final String STATE_KV_PREFIX = "msk-trigger-last-fired-state";

    @Schema(title = "AWS access key ID", description = "Optional static credential. If omitted, the default credentials provider chain is used.")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> accessKeyId;

    @Schema(title = "AWS secret access key", description = "Pairs with `accessKeyId` for static credentials.")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> secretKeyId;

    @Schema(title = "AWS session token", description = "Session token for temporary credentials.")
    @PluginProperty(secret = true, group = "connection")
    @ToString.Exclude
    protected Property<String> sessionToken;

    @Schema(title = "AWS region", description = "The AWS region for the MSK service.")
    @PluginProperty(group = "connection")
    protected Property<String> region;

    @Schema(title = "Endpoint override", description = "Override the default AWS endpoint URL.")
    @PluginProperty(group = "advanced")
    protected Property<String> endpointOverride;

    @Schema(
        title = "HTTP proxy used by the AWS clients this trigger builds",
        description = """
            Routes the AWS SDK calls made by the clients this trigger builds, including STS, through an HTTP proxy. The proxy is used only when `address` is set, and `port` is then required.
            `type` defaults to `DIRECT` and must be set to `HTTP`: `DIRECT` and `SOCKS` are rejected when `address` is set. When `username` is set, it is sent to the proxy with the optional `password` using Basic authentication.
            When a proxy is set, the JVM proxy properties and the `HTTP_PROXY` / `NO_PROXY` environment variables are ignored.

            ```yaml
            proxy:
              type: HTTP
              address: proxy.example.com
              port: 3128
              username: "{{ secret('PROXY_USERNAME') }}"
              password: "{{ secret('PROXY_PASSWORD') }}"
            ```"""
    )
    @PluginProperty(group = "connection")
    @ToString.Exclude
    protected ProxyConfiguration proxy;

    @Schema(title = "STS role ARN", description = "IAM role ARN to assume via STS before making API calls.")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> stsRoleArn;

    @Schema(title = "STS role external ID", description = "External ID to pass when assuming the STS role.")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> stsRoleExternalId;

    @Schema(title = "STS role session name", description = "Session name to use when assuming the STS role.")
    @PluginProperty(group = "advanced")
    protected Property<String> stsRoleSessionName;

    @Schema(title = "STS endpoint override", description = "Override the default STS endpoint URL.")
    @PluginProperty(group = "advanced")
    protected Property<String> stsEndpointOverride;

    @Builder.Default
    protected Property<Duration> stsRoleSessionDuration = Property.ofValue(AbstractConnectionInterface.AWS_MIN_STS_ROLE_SESSION_DURATION);

    @Schema(title = "Poll interval", description = "How often to poll the cluster state. ISO-8601 duration, e.g. `PT1M`. Minimum recommended value: `PT30S`.")
    @PluginProperty(group = "main")
    @Builder.Default
    private final Duration interval = Duration.ofSeconds(60);

    @Schema(title = "Cluster ARN", description = "The Amazon Resource Name of the MSK cluster to monitor.")
    @PluginProperty(group = "main")
    @NotNull
    private Property<String> clusterArn;

    @Schema(
        title = "Target state",
        description = "The cluster state that triggers execution. Valid values: `ACTIVE`, `CREATING`, `DELETING`, `FAILED`, `HEALING`, `MAINTENANCE`, `REBOOTING_BROKER`, `UPDATING`."
    )
    @PluginProperty(group = "main")
    @NotNull
    private Property<ClusterState> targetState;

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        var runContext = conditionContext.getRunContext();
        var logger = runContext.logger();

        var rArn = runContext.render(clusterArn).as(String.class).orElseThrow();
        var rTargetState = runContext.render(targetState).as(ClusterState.class).orElseThrow();

        var kvStore = runContext.namespaceKv(context.getNamespace());
        var stateKey = STATE_KV_PREFIX + "-" + context.getFlowId() + "-" + this.getId();

        // Load last-fired state to avoid re-firing while cluster remains in target state
        String lastFiredState = null;
        try {
            var kvValue = kvStore.getValue(stateKey);
            if (kvValue.isPresent() && kvValue.get().value() instanceof byte[] bytes && bytes.length > 0) {
                lastFiredState = new String(bytes, StandardCharsets.UTF_8);
            }
        } catch (Exception e) {
            logger.debug("No previous trigger state found, treating as first run");
        }

        try (var client = client(runContext)) {
            var info = client.describeCluster(
                DescribeClusterRequest.builder().clusterArn(rArn).build()
            ).clusterInfo();

            var currentState = info.state();
            logger.debug("MSK cluster '{}' current state={}, waiting for {}", rArn, currentState, rTargetState);

            if (currentState != rTargetState) {
                // Clear persisted state so we re-fire if cluster transitions back into target later
                if (lastFiredState != null) {
                    kvStore.delete(stateKey);
                }
                return Optional.empty();
            }

            // Dedup: skip if we already fired for this state in a previous poll
            if (rTargetState.toString().equals(lastFiredState)) {
                logger.debug("MSK cluster '{}' already fired for state={}, skipping", rArn, rTargetState);
                return Optional.empty();
            }

            // Persist fired state so subsequent polls don't re-fire
            kvStore.put(stateKey, new KVValueAndMetadata(
                new KVMetadata("MSK trigger last-fired state", (Duration) null),
                rTargetState.toString().getBytes(StandardCharsets.UTF_8)
            ));

            logger.debug("MSK cluster '{}' reached target state={}, firing trigger", rArn, rTargetState);
            var output = Output.builder()
                .clusterArn(rArn)
                .clusterState(currentState.toString())
                .build();
            return Optional.of(TriggerService.generateExecution(this, conditionContext, context, output));
        }
    }

    @VisibleForTesting
    KafkaClient client(RunContext runContext) throws Exception {
        var clientConfig = awsClientConfig(runContext);
        return ConnectionUtils.configureSyncClient(clientConfig, KafkaClient.builder()).build();
    }

    @SuperBuilder
    @Getter
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Output implements io.kestra.core.models.tasks.Output {

        @Schema(title = "Cluster ARN", description = "The ARN of the cluster that reached the target state.")
        private final String clusterArn;

        @Schema(title = "Cluster state", description = "The state the cluster reached, e.g. `ACTIVE`.")
        private final String clusterState;
    }
}
