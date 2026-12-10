package io.kestra.plugin.aws.kinesis;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import org.reactivestreams.Publisher;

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

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import software.amazon.awssdk.core.async.SdkPublisher;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;
import software.amazon.awssdk.services.kinesis.model.*;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger on Kinesis records (realtime)",
    description = "Subscribes to a Kinesis stream consumer and emits executions as records arrive using SubscribeToShard. Handles shard discovery on a schedule."
)
@Plugin(
    examples = {
        @Example(
            title = "Realtime Kinesis trigger",
            full = true,
            code = """
                id: realtime_kinesis
                namespace: company.team

                tasks:
                  - id: log
                    type: io.kestra.plugin.core.log.Log
                    message: "{{ trigger.data }}"

                triggers:
                  - id: realtime
                    type: io.kestra.plugin.aws.kinesis.RealtimeTrigger
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    region: eu-central-1
                    consumerArn: "arn:aws:kinesis:us-east-1:123456789012:stream/my-stream/consumer/kestra-app:1234abcd"
                    streamName: "stream"
                """
        )
    }
)
public class RealtimeTrigger extends AbstractTrigger implements RealtimeTriggerInterface, TriggerOutput<Consume.ConsumedRecord> {
    @Schema(
        title = "AWS access key ID",
        description = "Optional static credential. If omitted, the [default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) is used."
    )
    @PluginProperty(secret = true, group = "advanced")
    private Property<String> accessKeyId;

    @Schema(
        title = "AWS secret access key",
        description = "Pairs with `accessKeyId` for static credentials. If omitted, the [default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) is used."
    )
    @PluginProperty(secret = true, group = "advanced")
    private Property<String> secretKeyId;

    @Schema(
        title = "AWS session token for temporary credentials",
        description = "Used with STS- or SSO-issued temporary credentials. If omitted, the [default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) is used."
    )
    @PluginProperty(secret = true, group = "connection")
    private Property<String> sessionToken;

    @Schema(
        title = "AWS region with which the SDK should communicate"
    )
    @PluginProperty(group = "connection")
    private Property<String> region;

    @Schema(
        title = "The endpoint with which the SDK should communicate",
        description = "This property allows you to target a custom or AWS-compatible Kinesis endpoint (for example, a local test endpoint)."
    )
    @PluginProperty(group = "advanced")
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

    @Schema(
        title = "AWS STS Role",
        description = "The Amazon Resource Name (ARN) of the role to assume. If set the task will use the `StsAssumeRoleCredentialsProvider`. If no credentials are defined, we will use the [default credentials provider chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) to fetch credentials."
    )
    @PluginProperty(group = "advanced")
    protected Property<String> stsRoleArn;

    @Schema(
        title = "AWS STS External Id",
        description = " A unique identifier that might be required when you assume a role in another account. This property is only used when an `stsRoleArn` is defined."
    )
    @PluginProperty(group = "advanced")
    protected Property<String> stsRoleExternalId;

    @Schema(
        title = "AWS STS Session name",
        description = "This property is only used when an `stsRoleArn` is defined."
    )
    @PluginProperty(group = "advanced")
    protected Property<String> stsRoleSessionName;

    @Schema(
        title = "The AWS STS endpoint with which the SDKClient should communicate"
    )
    @PluginProperty(group = "advanced")
    protected Property<String> stsEndpointOverride;

    @Builder.Default
    @Schema(
        title = "AWS STS Session duration",
        description = "The duration of the role session (default: 15 minutes, i.e., PT15M). This property is only used when an `stsRoleArn` is defined."
    )
    @PluginProperty(group = "execution")
    protected Property<Duration> stsRoleSessionDuration = Property.ofValue(AbstractConnectionInterface.AWS_MIN_STS_ROLE_SESSION_DURATION);

    @Schema(
        title = "Stream name",
        description = "Name of the Kinesis stream to subscribe to."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> streamName;

    @Builder.Default
    @Schema(
        title = "Iterator type",
        description = "Start position: LATEST, TRIM_HORIZON, AT_SEQUENCE_NUMBER, AFTER_SEQUENCE_NUMBER."
    )
    private Property<AbstractKinesis.IteratorType> iteratorType = Property.ofValue(AbstractKinesis.IteratorType.LATEST);

    @Schema(
        title = "Starting sequence number",
        description = "Required when iteratorType is AT_SEQUENCE_NUMBER or AFTER_SEQUENCE_NUMBER."
    )
    @PluginProperty(group = "advanced")
    private Property<String> startingSequenceNumber;

    @NotNull
    @Schema(
        title = "Consumer ARN",
        description = "ARN of a registered stream consumer for enhanced fan-out."
    )
    @PluginProperty(group = "main")
    private Property<String> consumerArn;

    @Builder.Default
    @Getter(AccessLevel.NONE)
    @Schema(title = "Is active")
    private final AtomicBoolean isActive = new AtomicBoolean(true);

    @Builder.Default
    @Getter(AccessLevel.NONE)
    @Schema(title = "Wait for termination")
    private final CountDownLatch waitForTermination = new CountDownLatch(1);

    @Builder.Default
    @Schema(title = "Shard discovery interval")
    private Property<Duration> shardDiscoveryInterval = Property.ofValue(Duration.ofSeconds(30));

    @VisibleForTesting
    Consume consumeTask() {
        return Consume.builder()
            .streamName(streamName)
            .region(region)
            .accessKeyId(accessKeyId)
            .secretKeyId(secretKeyId)
            .sessionToken(sessionToken)
            .endpointOverride(endpointOverride)
            .proxy(proxy)
            .stsRoleArn(stsRoleArn)
            .stsRoleExternalId(stsRoleExternalId)
            .stsRoleSessionName(stsRoleSessionName)
            .stsEndpointOverride(stsEndpointOverride)
            .stsRoleSessionDuration(stsRoleSessionDuration)
            .build();
    }

    @Override
    public Publisher<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) {
        RunContext runContext = conditionContext.getRunContext();

        var task = consumeTask();

        return Flux.from(createFlux(task, runContext))
            .map(
                record -> TriggerService.generateRealtimeExecution(
                    this, conditionContext, context, record
                )
            );
    }

    private Publisher<Consume.ConsumedRecord> createFlux(Consume task, RunContext runContext) {
        return Flux.create(sink ->
        {
            try (KinesisAsyncClient client = task.asyncClient(runContext)) {

                var rStreamName = runContext.render(streamName).as(String.class).orElseThrow();
                var rConsumerArn = runContext.render(consumerArn).as(String.class).orElseThrow();

                ShardManager manager = new ShardManager(
                    client, sink, runContext, rStreamName, rConsumerArn, runContext.render(shardDiscoveryInterval).as(Duration.class).orElse(Duration.ofSeconds(30))
                );

                manager.start();

                waitForTermination.await();
                manager.stop();

            } catch (Exception e) {
                sink.error(e);
            } finally {
                sink.complete();
            }
        });
    }

    private class ShardManager {
        @Schema(title = "Client")
        private final KinesisAsyncClient client;
        @Schema(title = "Sink")
        private final FluxSink<Consume.ConsumedRecord> sink;
        @Schema(title = "Run context")
        private final RunContext runContext;

        @Schema(title = "Stream")
        private final String stream;
        @Schema(title = "Consumer arn")
        private final String consumerArn;
        @Schema(title = "Rediscovery interval")
        private final Duration rediscoveryInterval;

        @Schema(title = "Scheduler")
        private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

        @Schema(title = "Subscribers")
        private final ConcurrentHashMap<String, ShardSubscriber> subscribers = new ConcurrentHashMap<>();

        ShardManager(KinesisAsyncClient client, FluxSink<Consume.ConsumedRecord> sink, RunContext runContext, String stream, String consumerArn, Duration rediscoveryInterval) {
            this.client = client;
            this.sink = sink;
            this.runContext = runContext;
            this.stream = stream;
            this.consumerArn = consumerArn;
            this.rediscoveryInterval = rediscoveryInterval;
        }

        void start() {
            discoverShards();

            scheduler.scheduleAtFixedRate(
                this::discoverShards,
                rediscoveryInterval.toSeconds(),
                rediscoveryInterval.toSeconds(),
                TimeUnit.SECONDS
            );
        }

        void stop() {
            scheduler.shutdownNow();
            subscribers.values().forEach(ShardSubscriber::stop);
        }

        private void discoverShards() {
            if (!isActive.get()) {
                return;
            }

            try {
                var shards = AbstractKinesis.listShards(stream, request -> client.listShards(request).get());

                for (Shard shard : shards) {
                    subscribers.computeIfAbsent(shard.shardId(), sid ->
                    {
                        try {
                            return new ShardSubscriber(
                                client, sink, runContext,
                                stream, consumerArn, sid,
                                getInitialStartingPosition(runContext)
                            );
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }).startSubscription();
                }

            } catch (Exception e) {
                sink.error(e);
            }
        }

        private StartingPosition getInitialStartingPosition(RunContext runContext) throws Exception {
            AbstractKinesis.IteratorType rIteratorType = runContext.render(iteratorType).as(AbstractKinesis.IteratorType.class).orElse(AbstractKinesis.IteratorType.LATEST);

            if (rIteratorType == AbstractKinesis.IteratorType.AT_SEQUENCE_NUMBER || rIteratorType == AbstractKinesis.IteratorType.AFTER_SEQUENCE_NUMBER) {
                return StartingPosition.builder()
                    .type(rIteratorType.name())
                    .sequenceNumber(runContext.render(startingSequenceNumber).as(String.class).orElseThrow())
                    .build();
            }

            return StartingPosition.builder()
                .type(rIteratorType.name())
                .build();
        }
    }

    private class ShardSubscriber {
        @Schema(title = "Client")
        private final KinesisAsyncClient client;
        @Schema(title = "Sink")
        private final FluxSink<Consume.ConsumedRecord> sink;
        @Schema(title = "Run context")
        private final RunContext runContext;

        @Schema(title = "Stream")
        private final String stream;
        @Schema(title = "Consumer arn")
        private final String consumerArn;

        @Schema(title = "Shard id")
        private final String shardId;
        @Schema(title = "Last seq")
        private volatile String lastSeq;
        @Schema(title = "Starting position")
        private StartingPosition startingPosition;

        @Schema(title = "Running")
        private final AtomicBoolean running = new AtomicBoolean(false);

        ShardSubscriber(KinesisAsyncClient client, FluxSink<Consume.ConsumedRecord> sink, RunContext runContext, String stream, String consumerArn, String shardId,
            StartingPosition startingPosition) {
            this.client = client;
            this.sink = sink;
            this.runContext = runContext;

            this.stream = stream;
            this.consumerArn = consumerArn;
            this.shardId = shardId;
            this.startingPosition = startingPosition;
        }

        void startSubscription() {
            if (!running.compareAndSet(false, true))
                return;

            subscribeOnce();
        }

        void stop() {
            running.set(false);
        }

        private void subscribeOnce() {
            if (!running.get()) {
                return;
            }

            StartingPosition pos = (lastSeq != null) ? StartingPosition.builder()
                .type(ShardIteratorType.AFTER_SEQUENCE_NUMBER)
                .sequenceNumber(lastSeq)
                .build() : startingPosition;

            SubscribeToShardRequest req = SubscribeToShardRequest.builder()
                .consumerARN(consumerArn)
                .shardId(shardId)
                .startingPosition(pos)
                .build();

            client.subscribeToShard(req, new SubscribeToShardResponseHandler() {

                @Override
                public void responseReceived(SubscribeToShardResponse response) {
                }

                @Override
                public void onEventStream(SdkPublisher<SubscribeToShardEventStream> publisher) {
                    publisher.subscribe(evt ->
                    {
                        if (evt instanceof SubscribeToShardEvent e) {
                            e.records().forEach(record ->
                            {
                                lastSeq = record.sequenceNumber();

                                sink.next(
                                    Consume.ConsumedRecord.builder()
                                        .shardId(shardId)
                                        .partitionKey(record.partitionKey())
                                        .sequenceNumber(record.sequenceNumber())
                                        .data(record.data().asUtf8String())
                                        .approximateArrivalTimestamp(record.approximateArrivalTimestamp())
                                        .build()
                                );
                            });
                        }
                    });
                }

                @Override
                public void exceptionOccurred(Throwable throwable) {
                    if (running.get() && isActive.get()) {
                        resubscribe();
                    }
                }

                @Override
                public void complete() {
                    if (running.get() && isActive.get()) {
                        resubscribe();
                    }
                }
            });
        }

        private void resubscribe() {
            CompletableFuture.runAsync(() ->
            {
                if (!running.get())
                    return;
                try {
                    Thread.sleep(250);
                } catch (InterruptedException ignored) {
                }
                subscribeOnce();
            });
        }
    }

    @Override
    public void stop() {
        stop(false);
    }

    @Override
    public void kill() {
        stop(true);
    }

    private void stop(boolean wait) {
        if (!isActive.compareAndSet(true, false))
            return;

        waitForTermination.countDown();

        if (wait) {
            try {
                waitForTermination.await();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
