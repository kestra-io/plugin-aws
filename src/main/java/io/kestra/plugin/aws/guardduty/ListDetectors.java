package io.kestra.plugin.aws.guardduty;

import java.util.List;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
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
    title = "List GuardDuty detectors",
    description = """
        Returns the GuardDuty detector IDs of the account in the given region. GuardDuty has at most one detector per region, \
        so an empty list means that GuardDuty was never enabled there. \
        A suspended detector may still be listed."""
)
@Plugin(
    examples = {
        @Example(
            title = "Fail when a region has no GuardDuty detector.",
            full = true,
            code = """
                id: guardduty_check_detector
                namespace: company.security

                tasks:
                  - id: detectors
                    type: io.kestra.plugin.aws.guardduty.ListDetectors
                    region: eu-west-1
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"

                  - id: fail_if_missing
                    type: io.kestra.plugin.core.execution.Fail
                    condition: "{{ outputs.detectors.count == 0 }}"
                    errorMessage: No GuardDuty detector in eu-west-1
                """
        )
    }
)
public class ListDetectors extends AbstractGuardDuty implements RunnableTask<ListDetectors.Output> {
    @Override
    public Output run(RunContext runContext) throws Exception {
        try (var client = client(runContext)) {
            var detectorIds = GuardDutyService.listDetectorIds(client);
            return Output.builder()
                .detectorIds(detectorIds)
                .count(detectorIds.size())
                .build();
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Detector IDs")
        private final List<String> detectorIds;

        @Schema(title = "Detector count")
        private final Integer count;
    }
}
