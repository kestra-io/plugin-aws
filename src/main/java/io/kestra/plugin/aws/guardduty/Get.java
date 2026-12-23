package io.kestra.plugin.aws.guardduty;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Get GuardDuty findings by ID",
    description = """
        Returns the full content of the given findings, in the same order. IDs that GuardDuty does not return are logged as a warning."""
)
@Plugin(
    examples = {
        @Example(
            title = "Read a finding and log its title and severity.",
            full = true,
            code = """
                id: guardduty_get_finding
                namespace: company.security

                inputs:
                  - id: findingId
                    type: STRING

                tasks:
                  - id: get_finding
                    type: io.kestra.plugin.aws.guardduty.Get
                    region: eu-west-1
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    findingIds:
                      - "{{ inputs.findingId }}"

                  - id: log_finding
                    type: io.kestra.plugin.core.log.Log
                    message: "{{ outputs.get_finding.findings[0].title }} (severity {{ outputs.get_finding.findings[0].severity }})"
                """
        )
    }
)
public class Get extends AbstractFindingTask implements RunnableTask<Get.Output> {
    @Schema(
        title = "Finding IDs",
        description = """
            The findings to read. More than 50 IDs are sent in several requests. An empty list returns no finding."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<List<String>> findingIds;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rFindingIds = renderFindingIds(runContext, findingIds);
        var findings = new ArrayList<Map<String, Object>>();

        if (!rFindingIds.isEmpty()) {
            try (var client = client(runContext)) {
                var rDetectorId = GuardDutyService.resolveDetectorId(runContext, client, detectorId);
                for (var batch : GuardDutyService.batches(rFindingIds)) {
                    findings.addAll(GuardDutyService.getFindings(client, rDetectorId, batch));
                }
            }
        }

        if (findings.size() < rFindingIds.size()) {
            var foundIds = findings.stream().map(finding -> finding.get("id")).collect(Collectors.toSet());
            runContext.logger().warn("GuardDuty did not return these findings: {}", rFindingIds.stream().filter(id -> !foundIds.contains(id)).toList());
        }

        return Output.builder()
            .findings(findings)
            .count(findings.size())
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Findings", description = "The full findings, with the field names of the GuardDuty API.")
        private final List<Map<String, Object>> findings;

        @Schema(title = "Finding count")
        private final Integer count;
    }
}
