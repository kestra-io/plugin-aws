package io.kestra.plugin.aws.guardduty;

import java.util.List;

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
    title = "Archive or unarchive GuardDuty findings",
    description = """
        Moves findings out of the active queue, or back into it with `action: UNARCHIVE`. In a multi-account setup, only the GuardDuty administrator \
        account can archive findings, not the member accounts."""
)
@Plugin(
    examples = {
        @Example(
            title = "Rate a finding as useful, then archive it.",
            full = true,
            code = """
                id: guardduty_triage_finding
                namespace: company.security

                inputs:
                  - id: findingId
                    type: STRING

                tasks:
                  - id: feedback
                    type: io.kestra.plugin.aws.guardduty.UpdateFeedback
                    region: eu-west-1
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    findingIds:
                      - "{{ inputs.findingId }}"
                    feedback: USEFUL
                    comment: "Confirmed by SOC, remediation flow {{ execution.id }}"

                  - id: archive
                    type: io.kestra.plugin.aws.guardduty.Archive
                    region: eu-west-1
                    accessKeyId: "{{ secret('AWS_ACCESS_KEY_ID') }}"
                    secretKeyId: "{{ secret('AWS_SECRET_KEY_ID') }}"
                    findingIds:
                      - "{{ inputs.findingId }}"
                """
        )
    }
)
public class Archive extends AbstractFindingTask implements RunnableTask<Archive.Output> {
    @Schema(
        title = "Finding IDs",
        description = """
            The findings to update. More than 50 IDs are sent in several requests. An empty list does nothing."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<List<String>> findingIds;

    @Schema(title = "Action", description = "`ARCHIVE` (default) or `UNARCHIVE`.")
    @NotNull
    @Builder.Default
    @PluginProperty(group = "main")
    private Property<Action> action = Property.ofValue(Action.ARCHIVE);

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rFindingIds = renderFindingIds(runContext, findingIds);
        var rAction = runContext.render(action).as(Action.class).orElse(Action.ARCHIVE);

        if (!rFindingIds.isEmpty()) {
            try (var client = client(runContext)) {
                var rDetectorId = GuardDutyService.resolveDetectorId(runContext, client, detectorId);
                for (var batch : GuardDutyService.batches(rFindingIds)) {
                    switch (rAction) {
                        case ARCHIVE -> client.archiveFindings(request -> request.detectorId(rDetectorId).findingIds(batch));
                        case UNARCHIVE -> client.unarchiveFindings(request -> request.detectorId(rDetectorId).findingIds(batch));
                    }
                }
            }
        }

        return Output.builder().count(rFindingIds.size()).build();
    }

    public enum Action {
        ARCHIVE,
        UNARCHIVE
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Finding count", description = "Number of distinct finding IDs sent to GuardDuty.")
        private final Integer count;
    }
}
