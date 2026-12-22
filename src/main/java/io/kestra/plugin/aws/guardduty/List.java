package io.kestra.plugin.aws.guardduty;

import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Map;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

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
import software.amazon.awssdk.services.guardduty.model.OrderBy;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "List GuardDuty findings",
    description = """
        Lists the findings that match the filters, most recently updated first, and by default writes their full content to internal storage. \
        Archived findings are left out unless `includeArchived` is true."""
)
@Plugin(
    examples = {
        @Example(
            title = "Store the active findings with a high or critical severity.",
            full = true,
            code = """
                id: guardduty_list_high_findings
                namespace: company.security

                inputs:
                  - id: region
                    type: STRING
                    defaults: eu-west-1

                tasks:
                  - id: list_findings
                    type: io.kestra.plugin.aws.guardduty.List
                    region: "{{ inputs.region }}"
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    minSeverity: 7

                  - id: log_count
                    type: io.kestra.plugin.core.log.Log
                    message: "{{ outputs.list_findings.count }} findings stored at {{ outputs.list_findings.uri }}"
                """
        ),
        @Example(
            title = "Archive up to 500 low severity findings about port probes.",
            full = true,
            code = """
                id: guardduty_archive_port_probes
                namespace: company.security

                tasks:
                  - id: list_findings
                    type: io.kestra.plugin.aws.guardduty.List
                    region: eu-west-1
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    criteria:
                      type:
                        eq:
                          - "Recon:EC2/PortProbeUnprotectedPort"
                      severity:
                        lt: 4
                    hydrate: false
                    maxResults: 500

                  - id: archive
                    type: io.kestra.plugin.aws.guardduty.Archive
                    region: eu-west-1
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    findingIds: "{{ outputs.list_findings.ids }}"
                """
        )
    }
)
public class List extends AbstractFindingTask implements RunnableTask<List.Output> {
    private static final int DEFAULT_MAX_RESULTS = 50;
    private static final int MAX_MAX_RESULTS = 10_000;

    @Schema(
        title = "Finding criteria",
        description = """
            Conditions per finding field, as in the [ListFindings API](https://docs.aws.amazon.com/guardduty/latest/APIReference/API_ListFindings.html). \
            The operators are `eq`, `neq` (one or more values), and `gt`, `gte`, `lt`, `lte` (a whole number). \
            Dates such as `updatedAt` are compared as epoch milliseconds."""
    )
    @PluginProperty(group = "processing")
    private Property<Map<String, Object>> criteria;

    @Schema(
        title = "Minimum severity",
        description = """
            Only return findings with this severity or a higher one, between 0 and 10. GuardDuty rates findings from 1.0 to 3.9 as low, \
            4.0 to 6.9 as medium, 7.0 to 8.9 as high and 9.0 to 10.0 as critical. Cannot be combined with a `severity` condition in `criteria`."""
    )
    @PluginProperty(group = "processing")
    private Property<@Min(FindingFilter.MIN_SEVERITY) @Max(FindingFilter.MAX_SEVERITY) Integer> minSeverity;

    @Schema(
        title = "Include archived findings",
        description = """
            Default false. A `service.archived` condition in `criteria` takes precedence."""
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<Boolean> includeArchived = Property.ofValue(false);

    @Schema(
        title = "Maximum number of findings",
        description = """
            The task returns the most recently updated ones, and logs a warning when more were available. Default 50, between 1 and 10000."""
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<@Min(1) @Max(MAX_MAX_RESULTS) Integer> maxResults = Property.ofValue(DEFAULT_MAX_RESULTS);

    @Schema(
        title = "Fetch the full findings",
        description = """
            Default true. When false, the task only returns the finding `ids`, whatever `fetchType` is."""
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<Boolean> hydrate = Property.ofValue(true);

    @Schema(
        title = "Fetch strategy",
        description = """
            Default STORE writes the findings to an ION file in internal storage. FETCH returns them in `findings`, \
            FETCH_ONE returns the most recently updated one in `finding`, and NONE only returns the `ids` and the `count`."""
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<FetchType> fetchType = Property.ofValue(FetchType.STORE);

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rFetchType = runContext.render(fetchType).as(FetchType.class).orElse(FetchType.STORE);
        var rHydrate = runContext.render(hydrate).as(Boolean.class).orElse(true);
        var rMaxResults = runContext.render(maxResults).as(Integer.class).orElse(DEFAULT_MAX_RESULTS);
        if (rMaxResults < 1 || rMaxResults > MAX_MAX_RESULTS) {
            throw new IllegalArgumentException("maxResults must be between 1 and " + MAX_MAX_RESULTS + ", got " + rMaxResults);
        }
        var conditions = FindingFilter.conditions(
            runContext.render(criteria).asMap(String.class, Object.class),
            runContext.render(minSeverity).as(Integer.class).orElse(null),
            runContext.render(includeArchived).as(Boolean.class).orElse(false)
        );

        try (var client = client(runContext)) {
            var rDetectorId = GuardDutyService.resolveDetectorId(runContext, client, detectorId);
            var request = GuardDutyService.findingsRequest(rDetectorId, conditions, OrderBy.DESC);
            var listed = GuardDutyService.listFindingIds(client, request, rFetchType == FetchType.FETCH_ONE ? 1 : rMaxResults);
            if (listed.truncated() && rFetchType != FetchType.FETCH_ONE) {
                runContext.logger().warn("Stopped at maxResults={}, more findings are available. Increase maxResults or narrow the filters.", rMaxResults);
            }

            var output = Output.builder()
                .ids(listed.ids())
                .count(listed.ids().size())
                .truncated(listed.truncated());
            if (rHydrate) {
                switch (rFetchType) {
                    case FETCH -> output.findings(fetch(client, rDetectorId, listed.ids()));
                    case FETCH_ONE -> output.finding(fetch(client, rDetectorId, listed.ids()).stream().findFirst().orElse(null));
                    case STORE -> output.uri(store(runContext, client, rDetectorId, listed.ids()));
                    case NONE -> {
                    }
                }
            }
            return output.build();
        }
    }

    private static java.util.List<Map<String, Object>> fetch(GuardDutyClient client, String detectorId, java.util.List<String> ids) {
        var findings = new ArrayList<Map<String, Object>>();
        for (var batch : GuardDutyService.batches(ids)) {
            findings.addAll(GuardDutyService.getFindings(client, detectorId, batch));
        }
        return findings;
    }

    private static URI store(RunContext runContext, GuardDutyClient client, String detectorId, java.util.List<String> ids) throws IOException {
        var tempFile = runContext.workingDir().createTempFile(".ion").toFile();
        try (var out = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE)) {
            for (var batch : GuardDutyService.batches(ids)) {
                for (var finding : GuardDutyService.getFindings(client, detectorId, batch)) {
                    FileSerde.write(out, finding);
                }
            }
        }
        return runContext.storage().putFile(tempFile);
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Finding IDs", description = "Most recently updated first.")
        private final java.util.List<String> ids;

        @Schema(title = "Findings", description = "The full findings when `fetchType` is FETCH, with the field names of the GuardDuty API.")
        private final java.util.List<Map<String, Object>> findings;

        @Schema(title = "First finding", description = "The most recently updated finding when `fetchType` is FETCH_ONE.")
        private final Map<String, Object> finding;

        @Schema(title = "Stored findings URI", description = "Internal storage URI of an ION file with the full findings when `fetchType` is STORE.")
        private final URI uri;

        @Schema(title = "Finding count", description = "Number of finding IDs returned.")
        private final Integer count;

        @Schema(title = "Truncated", description = "True when more findings matched the filters than the ones returned.")
        private final Boolean truncated;
    }
}
