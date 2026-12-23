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
    title = "Rate GuardDuty findings",
    description = """
        Marks findings as useful or not useful, with an optional comment."""
)
@Plugin(
    examples = {
        @Example(
            title = "Mark a finding as a false positive.",
            full = true,
            code = """
                id: guardduty_false_positive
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
                    feedback: NOT_USEFUL
                    comment: "Expected traffic from the vulnerability scanner"
                """
        )
    }
)
public class UpdateFeedback extends AbstractFindingTask implements RunnableTask<UpdateFeedback.Output> {
    @Schema(
        title = "Finding IDs",
        description = """
            The findings to rate. More than 50 IDs are sent in several requests. An empty list does nothing."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<List<String>> findingIds;

    @Schema(title = "Feedback", description = "`USEFUL` or `NOT_USEFUL`.")
    @NotNull
    @PluginProperty(group = "main")
    private Property<Feedback> feedback;

    @Schema(title = "Comment", description = "Additional feedback stored with the rating.")
    @PluginProperty(group = "processing")
    private Property<String> comment;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rFindingIds = renderFindingIds(runContext, findingIds);
        var rFeedback = runContext.render(feedback).as(Feedback.class)
            .orElseThrow(() -> new IllegalArgumentException("feedback is required"));
        var rComment = runContext.render(comment).as(String.class).orElse(null);

        if (!rFindingIds.isEmpty()) {
            try (var client = client(runContext)) {
                var rDetectorId = GuardDutyService.resolveDetectorId(runContext, client, detectorId);
                for (var batch : GuardDutyService.batches(rFindingIds)) {
                    client.updateFindingsFeedback(
                        request -> request.detectorId(rDetectorId).findingIds(batch).feedback(rFeedback.name()).comments(rComment)
                    );
                }
            }
        }

        return Output.builder().count(rFindingIds.size()).build();
    }

    public enum Feedback {
        USEFUL,
        NOT_USEFUL
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Finding count", description = "Number of distinct finding IDs sent to GuardDuty.")
        private final Integer count;
    }
}
