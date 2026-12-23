package io.kestra.plugin.aws.guardduty;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.google.common.annotations.VisibleForTesting;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.StatefulTriggerInterface;
import io.kestra.core.models.triggers.StatefulTriggerService;
import io.kestra.core.models.triggers.TriggerContext;
import io.kestra.core.models.triggers.TriggerOutput;
import io.kestra.core.models.triggers.TriggerService;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.aws.shared.ConnectionUtils;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import software.amazon.awssdk.services.guardduty.GuardDutyClient;
import software.amazon.awssdk.services.guardduty.model.Condition;
import software.amazon.awssdk.services.guardduty.model.OrderBy;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Trigger a flow on new or updated GuardDuty findings",
    description = """
        Polls GuardDuty and starts one execution for the findings created or updated since the previous poll, with their full content in an ION file in \
        internal storage. The first poll starts from the current time, so existing findings do not start an execution until GuardDuty updates them. \
        A finding fires again each time GuardDuty updates it, for example when the same activity is seen again. The findings already reported are remembered \
        in the namespace KV store. If reading GuardDuty or storing the findings fails, the next poll reports them again."""
)
@Plugin(
    examples = {
        @Example(
            title = "Start a flow on each new critical finding of two types.",
            full = true,
            code = """
                id: guardduty_on_new_finding
                namespace: company.security

                tasks:
                  - id: notify
                    type: io.kestra.plugin.core.log.Log
                    message: "{{ trigger.count }} new GuardDuty finding(s), stored in {{ trigger.uri }}"

                triggers:
                  - id: on_finding
                    type: io.kestra.plugin.aws.guardduty.Trigger
                    interval: PT2M
                    region: eu-west-1
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    minSeverity: 9
                    findingTypes:
                      - "AttackSequence:IAM/CompromisedCredentials"
                      - "AttackSequence:S3/CompromisedData"
                """
        )
    }
)
public class Trigger extends AbstractGuardDutyTrigger implements TriggerOutput<Trigger.Output> {
    static final Duration DEFAULT_LOOKBACK = Duration.ofHours(1);
    static final Duration MAX_LOOKBACK = Duration.ofDays(1);
    static final int DEFAULT_MAX_RESULTS = 50;
    static final int MAX_MAX_RESULTS = 1000;

    /** State entry that holds the start of the next window. The other entries are finding IDs, which are hexadecimal. */
    static final String WINDOW_START = "__window_start__";

    @Schema(title = "Poll interval", description = "How often to poll GuardDuty. Default `PT5M`.")
    @PluginProperty(group = "main")
    @Builder.Default
    private final Duration interval = Duration.ofMinutes(5);

    @Schema(
        title = "Detector ID",
        description = """
            The GuardDuty detector to poll. When not set, the trigger looks it up with `ListDetectors`: an account has one detector per region."""
    )
    @PluginProperty(group = "main")
    private Property<String> detectorId;

    @Schema(
        title = "Minimum severity",
        description = """
            Only report findings with this severity or a higher one, between 0 and 10. GuardDuty rates findings from 1.0 to 3.9 as low, \
            4.0 to 6.9 as medium, 7.0 to 8.9 as high and 9.0 to 10.0 as critical."""
    )
    @PluginProperty(group = "processing")
    private Property<@Min(FindingFilter.MIN_SEVERITY) @Max(FindingFilter.MAX_SEVERITY) Integer> minSeverity;

    @Schema(
        title = "Finding types",
        description = """
            Only report findings of these [types](https://docs.aws.amazon.com/guardduty/latest/ug/guardduty_finding-types-active.html), at most 50. \
            All types when not set."""
    )
    @PluginProperty(group = "processing")
    private Property<List<String>> findingTypes;

    @Schema(title = "Include archived findings", description = "Default false.")
    @NotNull
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<Boolean> includeArchived = Property.ofValue(false);

    @Schema(
        title = "Maximum number of findings per execution",
        description = """
            When more findings are waiting, the oldest ones are reported first and the next polls report the others. Default 50, between 1 and 1000."""
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<@Min(1) @Max(MAX_MAX_RESULTS) Integer> maxResults = Property.ofValue(DEFAULT_MAX_RESULTS);

    @Schema(
        title = "Lookback",
        description = """
            How far before the previous poll each poll reads again, to catch the findings that GuardDuty makes visible late. \
            Findings already reported do not fire twice. Default `PT1H`, between `PT0S` and `P1D`: a longer period makes each poll slower and closer to the \
            AWS request limits."""
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Duration> lookback = Property.ofValue(DEFAULT_LOOKBACK);

    @Schema(
        title = "State key",
        description = """
            Namespace KV key under which the trigger saves the findings already reported. Defaults to a key derived from the namespace, flow and trigger IDs. \
            Set it to keep the state when you rename the flow or the trigger. Do not share it between triggers."""
    )
    @PluginProperty(group = "advanced")
    private Property<String> stateKey;

    /** New findings of one poll, and the time up to which every finding was read. */
    private record Poll(List<Map<String, Object>> findings, Instant readUntil) {
    }

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        var runContext = conditionContext.getRunContext();
        var rLookback = runContext.render(lookback).as(Duration.class).orElse(DEFAULT_LOOKBACK);
        if (rLookback.isNegative() || rLookback.compareTo(MAX_LOOKBACK) > 0) {
            throw new IllegalArgumentException("lookback must be between PT0S and P1D, got " + rLookback);
        }
        var rStateKey = runContext.render(stateKey).as(String.class)
            .orElse(StatefulTriggerService.defaultKey(context.getNamespace(), context.getFlowId(), id));

        // GuardDuty filters by epoch milliseconds
        var pollStart = now().truncatedTo(ChronoUnit.MILLIS);
        var state = readState(runContext, rStateKey);
        var windowStart = Optional.ofNullable(state.remove(WINDOW_START))
            .map(StatefulTriggerService.Entry::modifiedAt)
            .orElse(null);
        if (windowStart == null) {
            // saved before calling AWS, so a first poll that fails does not move the start of the first window
            windowStart = pollStart;
            StatefulTriggerService.writeState(runContext, rStateKey, Map.of(WINDOW_START, windowEntry(windowStart)), Optional.empty());
        }

        var poll = poll(runContext, state, windowStart, pollStart);

        // never moves back, otherwise findings already forgotten would be read and reported again
        var overlapStart = poll.readUntil().minus(rLookback);
        var nextWindowStart = overlapStart.isAfter(windowStart) ? overlapStart : windowStart;
        state.values().removeIf(entry -> entry.modifiedAt().isBefore(nextWindowStart));
        state.put(WINDOW_START, windowEntry(nextWindowStart));

        if (poll.findings().isEmpty()) {
            StatefulTriggerService.writeState(runContext, rStateKey, state, Optional.empty());
            runContext.logger().debug("No new GuardDuty finding since {}", windowStart);
            return Optional.empty();
        }

        // in a file, because Kestra 2.x refuses a trigger event above 1 MiB, and the state is already saved by then
        var output = Output.builder()
            .uri(GuardDutyService.store(runContext, poll.findings().stream()))
            .ids(poll.findings().stream().map(finding -> (String) finding.get("id")).toList())
            .count(poll.findings().size())
            .build();
        var execution = TriggerService.generateExecution(this, conditionContext, context, output);

        // saved last, so the next poll reports the findings again when reading or storing them failed
        StatefulTriggerService.writeState(runContext, rStateKey, state, Optional.empty());
        return Optional.of(execution);
    }

    private static StatefulTriggerService.Entry windowEntry(Instant windowStart) {
        return StatefulTriggerService.Entry.candidate(WINDOW_START, null, windowStart);
    }

    /**
     * Reads the state, and fails when it exists but cannot be used: starting from now again would silently skip findings.
     */
    private static Map<String, StatefulTriggerService.Entry> readState(RunContext runContext, String key) throws Exception {
        var state = StatefulTriggerService.readState(runContext, key, Optional.empty());
        if (!state.containsKey(WINDOW_START) && runContext.namespaceKv(runContext.flowInfo().namespace()).exists(key)) {
            throw new IllegalStateException(
                "The KV entry '" + key + "' exists but is not a readable GuardDuty trigger state. Retry, or delete it to start again from the current time."
            );
        }
        return state;
    }

    private Poll poll(RunContext runContext, Map<String, StatefulTriggerService.Entry> state, Instant windowStart, Instant pollStart) throws Exception {
        var rMaxResults = runContext.render(maxResults).as(Integer.class).orElse(DEFAULT_MAX_RESULTS);
        if (rMaxResults < 1 || rMaxResults > MAX_MAX_RESULTS) {
            throw new IllegalArgumentException("maxResults must be between 1 and " + MAX_MAX_RESULTS + ", got " + rMaxResults);
        }
        var conditions = conditions(runContext, windowStart);

        // by ID, so a finding updated between two pages is reported once, with its latest content
        var newFindings = new LinkedHashMap<String, Map<String, Object>>();
        try (var client = client(runContext)) {
            var rDetectorId = GuardDutyService.resolveDetectorId(runContext, client, detectorId);
            var request = GuardDutyService.findingsRequest(rDetectorId, conditions, OrderBy.ASC).maxResults(GuardDutyService.MAX_BATCH_SIZE);
            String nextToken = null;
            do {
                var page = client.listFindings(request.nextToken(nextToken).build());
                var findings = GuardDutyService.getFindings(client, rDetectorId, page.findingIds());
                for (var finding : findings) {
                    var findingId = (String) finding.get("id");
                    var candidate = StatefulTriggerService.Entry.candidate(
                        findingId, (String) finding.get(GuardDutyService.UPDATED_AT), updatedAt(finding)
                    );
                    if (!StatefulTriggerService.computeAndUpdateState(state, candidate, StatefulTriggerInterface.On.CREATE_OR_UPDATE).fire()) {
                        continue;
                    }
                    newFindings.putLast(findingId, finding);
                    if (newFindings.size() == rMaxResults) {
                        return new Poll(List.copyOf(newFindings.values()), oldestUpdate(findings, pollStart));
                    }
                }
                nextToken = GuardDutyService.blankToNull(page.nextToken());
            } while (nextToken != null);
        }
        return new Poll(List.copyOf(newFindings.values()), pollStart);
    }

    /**
     * Where to resume after stopping inside a page. A finding can be updated after GuardDuty listed it, so the time of the last one read
     * may be later than findings not read yet. The oldest one of the page is safe, and the state skips what was already reported.
     */
    private static Instant oldestUpdate(List<Map<String, Object>> findings, Instant pollStart) {
        return findings.stream().map(Trigger::updatedAt).filter(pollStart::isAfter).min(Comparator.naturalOrder()).orElse(pollStart);
    }

    private static Instant updatedAt(Map<String, Object> finding) {
        return Instant.parse((String) finding.get(GuardDutyService.UPDATED_AT));
    }

    private Map<String, Condition> conditions(RunContext runContext, Instant windowStart) throws Exception {
        var conditions = FindingFilter.conditions(
            Map.of(),
            runContext.render(minSeverity).as(Integer.class).orElse(null),
            runContext.render(includeArchived).as(Boolean.class).orElse(false)
        );
        var rFindingTypes = runContext.render(findingTypes).asList(String.class);
        if (!rFindingTypes.isEmpty()) {
            conditions.put(FindingFilter.TYPE, FindingFilter.anyOf(rFindingTypes));
        }
        conditions.put(GuardDutyService.UPDATED_AT, Condition.builder().greaterThanOrEqual(windowStart.toEpochMilli()).build());
        return conditions;
    }

    private GuardDutyClient client(RunContext runContext) throws Exception {
        return ConnectionUtils.configureSyncClient(awsClientConfig(runContext), GuardDutyClient.builder()).build();
    }

    @VisibleForTesting
    Instant now() {
        return Instant.now();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Stored findings URI",
            description = "Internal storage URI of an ION file with the full findings, oldest update first, with the field names of the GuardDuty API."
        )
        private final URI uri;

        @Schema(title = "Finding IDs", description = "In the same order as the stored findings.")
        private final List<String> ids;

        @Schema(title = "Finding count")
        private final Integer count;
    }
}
