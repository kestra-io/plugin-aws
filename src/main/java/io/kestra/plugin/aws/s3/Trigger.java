package io.kestra.plugin.aws.s3;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Optional;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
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
import io.kestra.plugin.aws.s3.models.S3Object;
import io.kestra.plugin.aws.shared.AbstractConnectionInterface;
import io.kestra.plugin.aws.utils.KillableClientHolder;
import io.kestra.plugin.aws.utils.TriggerKilledException;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Min;
import lombok.*;
import lombok.experimental.SuperBuilder;

import static io.kestra.core.models.triggers.StatefulTriggerService.*;
import static io.kestra.core.utils.Rethrow.throwFunction;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger on S3 object creation/update",
    description = """
        Polls a bucket on a fixed interval, listing with prefix/regex filters. Downloads matched objects to internal storage and can move or delete them to prevent reprocessing. Maintains state per trigger to avoid duplicates.

        If the move or delete fails for an object, that object is not recorded in the state and is retried on the next poll.
        If the trigger is killed while the actions run, the remaining objects are not processed and are retried on the next poll, while the objects already processed still fire."""
)
@Plugin(
    examples = {
        @Example(
            title = "Wait for a list of files on a s3 bucket and iterate through the files",
            full = true,
            code = """
                id: s3_listen
                namespace: company.team

                tasks:
                  - id: each
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.objects | jq('.[].uri') }}"
                    tasks:
                      - id: log_file
                        type: io.kestra.plugin.core.log.Log
                        message: "{{ taskrun.value }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.aws.s3.Trigger
                    interval: "PT5M"
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    bucket: "my-bucket"
                    prefix: "sub-dir"
                    action: MOVE
                    moveTo:
                      key: archive
                      bucket: "new-bucket"
                """
        ),
        @Example(
            title = "Wait for a list of files on a s3 bucket and iterate through the files. Delete files manually after processing to prevent infinite triggering",
            full = true,
            code = """
                id: s3_listen
                namespace: company.team

                tasks:
                  - id: each
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.objects | jq('.[].key') }}"
                    tasks:
                      - id: log_file
                        type: io.kestra.plugin.core.log.Log
                        message: "{{ taskrun.value }}"

                      - id: delete
                        type: io.kestra.plugin.aws.s3.Delete
                        accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                        secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                        region: "eu-central-1"
                        bucket: "my-bucket"
                        key: "{{ taskrun.value }}"

                triggers:
                  - id: watch
                    type: io.kestra.plugin.aws.s3.Trigger
                    interval: "PT5M"
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    region: "eu-central-1"
                    bucket: "my-bucket"
                    prefix: "sub-dir"
                    action: NONE
                """
        )
    }
)
public class Trigger extends AbstractTrigger
    implements PollingTriggerInterface, TriggerOutput<Trigger.Output>, ListInterface, ActionInterface, AbstractS3ObjectInterface, AbstractConnectionInterface, StatefulTriggerInterface {
    @Builder.Default
    private final Duration interval = Duration.ofSeconds(60);

    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> accessKeyId;

    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> secretKeyId;

    @PluginProperty(secret = true, group = "advanced")
    @ToString.Exclude
    protected Property<String> sessionToken;

    protected Property<String> region;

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

    protected Property<String> requestPayer;

    protected Property<String> bucket;

    private Property<String> prefix;

    private Property<String> delimiter;

    private Property<String> marker;

    private Property<String> encodingType;

    @Builder.Default
    private Property<Integer> maxKeys = Property.ofValue(1000);

    private Property<String> expectedBucketOwner;

    protected Property<String> regexp;

    @Builder.Default
    protected final Property<Filter> filter = Property.ofValue(Filter.BOTH);

    private Property<ActionInterface.Action> action;

    private Copy.CopyObject moveTo;

    // Configuration for AWS STS AssumeRole
    protected Property<String> stsRoleArn;
    protected Property<String> stsRoleExternalId;
    protected Property<String> stsRoleSessionName;
    protected Property<String> stsEndpointOverride;
    @Builder.Default
    protected Property<Duration> stsRoleSessionDuration = Property.ofValue(AbstractConnectionInterface.AWS_MIN_STS_ROLE_SESSION_DURATION);

    @Builder.Default
    private Property<Boolean> compatibilityMode = Property.ofValue(false);

    @Builder.Default
    private Property<Boolean> forcePathStyle = Property.ofValue(false);

    @Builder.Default
    @Schema(
        title = "Trigger condition",
        description = "Which object events fire the trigger; defaults to CREATE_OR_UPDATE."
    )
    private final Property<On> on = Property.ofValue(On.CREATE_OR_UPDATE);

    @Builder.Default
    @Schema(
        title = "Max files",
        description = """
            The maximum number of objects to process per evaluation. The remaining new or updated objects are processed on later evaluations. Only the first `maxKeys` objects of the listing are considered. Defaults to 25, minimum 1."""
    )
    @PluginProperty(group = "execution")
    private Property<@Min(1) Integer> maxFiles = Property.ofValue(25);

    @Schema(
        title = "State key",
        description = "Key under which the trigger persists its dedup state; defaults to a stable per-trigger value."
    )
    private Property<String> stateKey;

    @Schema(
        title = "State TTL",
        description = "How long persisted dedup state is retained before matched objects can trigger again; unset means no expiry."
    )
    private Property<Duration> stateTtl;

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
    List listTask() {
        return List.builder()
            .id(this.id)
            .type(List.class.getName())
            .region(this.region)
            .endpointOverride(this.endpointOverride)
            .proxy(this.proxy)
            .accessKeyId(this.accessKeyId)
            .secretKeyId(this.secretKeyId)
            .sessionToken(this.sessionToken)
            .requestPayer(this.requestPayer)
            .bucket(this.bucket)
            .prefix(this.prefix)
            .delimiter(this.delimiter)
            .marker(this.marker)
            .encodingType(this.encodingType)
            .maxKeys(this.maxKeys)
            .expectedBucketOwner(this.expectedBucketOwner)
            .regexp(this.regexp)
            .filter(this.filter)
            // maxFiles applies to the objects that fire, after comparing the listing with the state
            .maxFiles(Property.ofValue(Integer.MAX_VALUE))
            .stsRoleArn(this.stsRoleArn)
            .stsRoleSessionName(this.stsRoleSessionName)
            .stsRoleExternalId(this.stsRoleExternalId)
            .stsRoleSessionDuration(this.stsRoleSessionDuration)
            .stsEndpointOverride(this.stsEndpointOverride)
            .compatibilityMode(this.compatibilityMode)
            .forcePathStyle(this.forcePathStyle)
            .build();
    }

    @VisibleForTesting
    Download downloadTask(S3Object object) {
        return Download.builder()
            .id(this.id)
            .type(Download.class.getName())
            .region(this.region)
            .endpointOverride(this.endpointOverride)
            .proxy(this.proxy)
            .accessKeyId(this.accessKeyId)
            .secretKeyId(this.secretKeyId)
            .sessionToken(this.sessionToken)
            .stsRoleArn(this.stsRoleArn)
            .stsRoleSessionName(this.stsRoleSessionName)
            .stsRoleExternalId(this.stsRoleExternalId)
            .stsRoleSessionDuration(this.stsRoleSessionDuration)
            .stsEndpointOverride(this.stsEndpointOverride)
            .requestPayer(this.requestPayer)
            .bucket(this.bucket)
            .key(Property.ofValue(object.getKey()))
            .compatibilityMode(this.compatibilityMode)
            .forcePathStyle(this.forcePathStyle)
            .build();
    }

    private Optional<Execution> doEvaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        var runContext = conditionContext.getRunContext();

        var rOn = runContext.render(on).as(On.class).orElse(On.CREATE_OR_UPDATE);
        var rStateKey = runContext.render(stateKey).as(String.class).orElse(StatefulTriggerService.defaultKey(context.getNamespace(), context.getFlowId(), id));
        var rStateTtl = runContext.render(stateTtl).as(Duration.class);
        var rBucket = runContext.render(bucket).as(String.class).orElse("");
        var rMaxFiles = runContext.render(maxFiles).as(Integer.class).orElse(25);

        var task = listTask();

        List.Output run = killable.run(() -> task.client(runContext), client -> task.run(runContext, client));

        if (run.getObjects().isEmpty()) {
            return Optional.empty();
        }

        var previousState = readState(runContext, rStateKey, rStateTtl);
        // State as read, to roll back the objects whose action fails so the next poll picks them up again.
        var stateAsRead = new HashMap<>(previousState);

        var candidates = new ArrayList<TriggeredObject>();
        var deferred = 0;
        for (var object : run.getObjects()) {
            if (S3Service.isDirectoryMarker(object)) {
                continue;
            }

            var uri = stateUri(rBucket, object.getKey());

            Instant modifiedAt = Optional.ofNullable(object.getLastModified()).orElse(Instant.now());
            String version = Optional.ofNullable(object.getEtag()).orElse(String.valueOf(modifiedAt.toEpochMilli()));

            var candidate = StatefulTriggerService.Entry.candidate(uri, version, modifiedAt);
            var change = computeAndUpdateState(previousState, candidate, rOn);

            if (!change.fire()) {
                continue;
            }

            if (candidates.size() >= rMaxFiles) {
                // over the limit: leave the state as it was so the object fires on a later evaluation
                restoreState(previousState, stateAsRead, uri);
                deferred++;
                continue;
            }

            candidates.add(
                TriggeredObject.builder()
                    .object(object)
                    .changeType(change.isNew() ? ChangeType.CREATE : ChangeType.UPDATE)
                    .build()
            );
        }

        if (deferred > 0) {
            runContext.logger().warn("{} objects exceeded the maxFiles limit ({}), they will be processed on a later evaluation.", deferred, rMaxFiles);
        }

        // Only fired objects move, so a seen sibling must not block a new one.
        S3Service.moveTargets(candidates.stream().map(TriggeredObject::toObject).toList(), this.action, this.moveTo, runContext, this);

        var toFire = candidates.stream()
            .map(throwFunction(triggered ->
            {
                var object = triggered.toObject();

                var download = downloadTask(object);

                var dlOut = killable.run(() -> download.asyncClient(runContext), client -> download.run(runContext, client));

                return TriggeredObject.builder()
                    .object(object.withUri(dlOut.getUri()))
                    .changeType(triggered.getChangeType())
                    .build();
            }))
            .toList();

        killable.throwIfKilled();

        // action before writeState: a failed object stays unseen and is retried next poll
        var fired = new ArrayList<TriggeredObject>();
        Exception actionFailure = null;
        TriggerKilledException killed = null;
        for (int i = 0; i < toFire.size(); i++) {
            var triggered = toFire.get(i);
            try {
                killable.throwIfKilled();
                killable.runWithoutClient(() -> S3Service.performAction(java.util.List.of(triggered.toObject()), this.action, this.moveTo, runContext, this, this));
                fired.add(triggered);
            } catch (TriggerKilledException e) {
                // keep what was already actioned (e.g. deleted), retry the rest
                killed = e;
                toFire.subList(i, toFire.size()).forEach(notActioned -> retryNextPoll(runContext, previousState, stateAsRead, rBucket, notActioned));
                break;
            } catch (Exception e) {
                retryNextPoll(runContext, previousState, stateAsRead, rBucket, triggered);
                runContext.logger().warn("Action failed for '{}', it will be retried on the next poll: {}", triggered.toObject().getKey(), e.getMessage());
                if (actionFailure == null) {
                    actionFailure = e;
                }
            }
        }

        writeState(runContext, rStateKey, previousState, rStateTtl);

        if (fired.isEmpty()) {
            if (killed != null) {
                throw killed;
            }
            if (actionFailure != null) {
                throw actionFailure;
            }
            return Optional.empty();
        }

        var output = Output.builder().objects(fired).build();
        Execution execution = TriggerService.generateExecution(this, conditionContext, context, output);

        return Optional.of(execution);
    }

    private static String stateUri(String rBucket, String key) {
        return String.format("s3://%s/%s", rBucket, key);
    }

    private static void restoreState(
        java.util.Map<String, StatefulTriggerService.Entry> state,
        java.util.Map<String, StatefulTriggerService.Entry> stateAsRead,
        String uri) {
        if (stateAsRead.containsKey(uri)) {
            state.put(uri, stateAsRead.get(uri));
        } else {
            state.remove(uri);
        }
    }

    /** Restores the state entry as read and drops the unused download, so the object is picked up again on the next poll. */
    private static void retryNextPoll(
        RunContext runContext,
        java.util.Map<String, StatefulTriggerService.Entry> state,
        java.util.Map<String, StatefulTriggerService.Entry> stateAsRead,
        String rBucket,
        TriggeredObject triggered) {
        restoreState(state, stateAsRead, stateUri(rBucket, triggered.toObject().getKey()));

        if (triggered.toObject().getUri() != null) {
            try {
                runContext.storage().deleteFile(triggered.toObject().getUri());
            } catch (Exception e) {
                runContext.logger().warn("Failed to delete the unused download of '{}': {}", triggered.toObject().getKey(), e.getMessage());
            }
        }
    }

    /**
     * {@inheritDoc}
     **/
    @Override
    public void kill() {
        killable.kill();
    }

    public enum ChangeType {
        CREATE,
        UPDATE
    }

    @Getter
    @AllArgsConstructor
    @Builder
    public static class TriggeredObject {
        @JsonUnwrapped
        private final S3Object object;
        private final ChangeType changeType;

        public S3Object toObject() {
            return object;
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "List of S3 objects that triggered the flow, each with its change type")
        private final java.util.List<TriggeredObject> objects;
    }
}
