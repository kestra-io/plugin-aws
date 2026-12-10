package io.kestra.plugin.aws.sqs;

import java.time.Duration;
import java.util.Optional;

import org.slf4j.Logger;

import com.google.common.annotations.VisibleForTesting;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.*;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.aws.shared.AbstractConnectionInterface;
import io.kestra.plugin.aws.sqs.model.SerdeType;
import io.kestra.plugin.aws.utils.KillableClientHolder;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger on SQS messages (batch polling)",
    description = "Polls a queue on an interval and creates an execution when messages are fetched, stopping at maxRecords or maxDuration. Messages are stored at trigger.uri; autoDelete controls deletion. For per-message realtime, use RealtimeTrigger."
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: sqs
                namespace: company.team

                tasks:
                  - id: log
                    type: io.kestra.plugin.core.log.Log
                    message: "{{ trigger.data }}"

                triggers:
                  - id: trigger
                    type: io.kestra.plugin.aws.sqs.Trigger
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    queueUrl: "https://sqs.eu-central-1.amazonaws.com/000000000000/test-queue"
                    maxRecords: 10
                """
        )
    }
)
public class Trigger extends AbstractTrigger implements PollingTriggerInterface, TriggerOutput<Consume.Output>, SqsConnectionInterface {

    @Schema(title = "Queue url")
    private Property<String> queueUrl;

    @Schema(title = "Access key id")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    private Property<String> accessKeyId;

    @Schema(title = "Secret key id")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    private Property<String> secretKeyId;

    @Schema(title = "Session token")
    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    private Property<String> sessionToken;

    @Schema(title = "Region")
    private Property<String> region;

    @Schema(title = "Endpoint override")
    private Property<String> endpointOverride;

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
    private ProxyConfiguration proxy;

    @Builder.Default
    @Schema(title = "Max concurrency")
    private Property<Integer> maxConcurrency = Property.ofValue(50);

    @Builder.Default
    @Schema(title = "Connection acquisition timeout")
    private Property<Duration> connectionAcquisitionTimeout = Property.ofValue(Duration.ofSeconds(5));

    @Builder.Default
    @Schema(title = "Interval")
    private final Duration interval = Duration.ofSeconds(60);

    @Schema(
        title = "Max records",
        description = "Stop after consuming this many messages."
    )
    @PluginProperty(group = "execution")
    private Property<Integer> maxRecords;

    @Schema(
        title = "Max duration",
        description = "Keep polling until this duration elapses, even if the queue is empty, or until maxRecords is reached."
    )
    @PluginProperty(group = "execution")
    private Property<Duration> maxDuration;

    @Builder.Default
    @NotNull
    @Schema(
        title = "Serde type",
        description = "Serializer/deserializer used for message bodies."
    )
    @PluginProperty(group = "main")
    private Property<SerdeType> serdeType = Property.ofValue(SerdeType.STRING);

    // Configuration for AWS STS AssumeRole
    @Schema(title = "Sts role arn")
    protected Property<String> stsRoleArn;
    @Schema(title = "Sts role external id")
    protected Property<String> stsRoleExternalId;
    @Schema(title = "Sts role session name")
    protected Property<String> stsRoleSessionName;
    @Schema(title = "Sts endpoint override")
    protected Property<String> stsEndpointOverride;
    @Builder.Default

    @Schema(title = "Sts role session duration")
    protected Property<Duration> stsRoleSessionDuration = Property.ofValue(AbstractConnectionInterface.AWS_MIN_STS_ROLE_SESSION_DURATION);

    @Builder.Default
    @Schema(
        title = "Auto delete",
        description = """
            If true (default), received messages are deleted from the queue once they are stored.
            A poll that fails or is killed deletes nothing, and its messages are delivered again once hidden time runs out.
            Set `maxRecords` to bound how many messages a poll holds, since SQS caps in-flight messages per queue.
            The evaluation fails when no delete succeeds."""
    )
    @PluginProperty(group = "destination")
    private Property<Boolean> autoDelete = Property.ofValue(true);

    @Builder.Default
    @Schema(
        title = "Visibility timeout",
        description = """
            Seconds a received message stays hidden, from 0 to 43200. Default 30s.
            With `autoDelete` and `maxDuration`, received messages stay hidden for the rest of the poll plus this value, so the poll has this many seconds after `maxDuration` to store and delete them. Past the 43200 cap, a message comes back mid-poll and the poll stops receiving.
            With `autoDelete` and no `maxDuration`, a poll stops receiving when one of its messages comes back, so it receives for about this many seconds at most."""
    )
    @PluginProperty(group = "execution")
    private Property<@Min(0) @Max(Consume.MAX_VISIBILITY_TIMEOUT) Integer> visibilityTimeout = Property.ofValue(30);

    @Builder.Default
    @Getter(AccessLevel.NONE)
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    private final transient KillableClientHolder killable = new KillableClientHolder();

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        return killable.evaluate(conditionContext.getRunContext().logger(), () -> doEvaluate(conditionContext, context));
    }

    @VisibleForTesting
    Consume consumeTask() {
        return Consume.builder()
            .queueUrl(queueUrl)
            .accessKeyId(accessKeyId)
            .autoDelete(this.autoDelete)
            .secretKeyId(secretKeyId)
            .sessionToken(sessionToken)
            .region(region)
            .endpointOverride(endpointOverride)
            .proxy(proxy)
            .maxRecords(this.maxRecords)
            .maxDuration(this.maxDuration)
            .serdeType(this.serdeType)
            .stsRoleArn(this.stsRoleArn)
            .stsRoleSessionName(this.stsRoleSessionName)
            .stsRoleExternalId(this.stsRoleExternalId)
            .stsRoleSessionDuration(this.stsRoleSessionDuration)
            .stsEndpointOverride(this.stsEndpointOverride)
            .visibilityTimeout(this.visibilityTimeout)
            .build();
    }

    private Optional<Execution> doEvaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        RunContext runContext = conditionContext.getRunContext();
        Logger logger = runContext.logger();

        var task = consumeTask();

        Consume.Output run = killable.run(() -> task.client(runContext), client -> task.run(runContext, client));

        if (logger.isDebugEnabled()) {
            logger.debug("Consumed '{}' messaged.", run.getCount());
        }

        if (run.getCount() == 0) {
            return Optional.empty();
        }

        Execution execution = TriggerService.generateExecution(this, conditionContext, context, run);

        return Optional.of(execution);
    }

    /**
     * {@inheritDoc}
     **/
    @Override
    public void kill() {
        killable.kill();
    }
}
