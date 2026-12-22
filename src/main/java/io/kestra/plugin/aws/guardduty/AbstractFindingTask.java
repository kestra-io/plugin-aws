package io.kestra.plugin.aws.guardduty;

import java.util.List;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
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
abstract class AbstractFindingTask extends AbstractGuardDuty {
    @Schema(
        title = "Detector ID",
        description = """
            The GuardDuty detector to use. When not set, the task looks it up with `ListDetectors`: an account has one detector per region."""
    )
    @PluginProperty(group = "main")
    protected Property<String> detectorId;

    /**
     * Renders a list of finding IDs without blanks and duplicates. An empty list is valid, so a triage flow with nothing to do succeeds.
     */
    protected static List<String> renderFindingIds(RunContext runContext, Property<List<String>> findingIds) throws IllegalVariableEvaluationException {
        return runContext.render(findingIds).asList(String.class).stream()
            .filter(id -> id != null && !id.isBlank())
            .distinct()
            .toList();
    }
}
