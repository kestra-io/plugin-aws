package io.kestra.plugin.aws.cli;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.runners.TaskCommands;
import io.kestra.core.models.tasks.runners.TaskRunner;
import io.kestra.core.models.tasks.runners.TaskRunnerDetailResult;
import io.kestra.core.models.tasks.runners.TaskRunnerResult;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertEquals;

@KestraTest
class AwsCLIContainerImageTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void containerImageExpressionIsRendered() throws Exception {
        var received = new AtomicReference<String>();
        var taskRunner = new TaskRunner<TaskRunnerDetailResult>() {
            @Override
            public TaskRunnerResult<TaskRunnerDetailResult> run(RunContext runContext, TaskCommands taskCommands, List<String> filesToDownload) {
                received.set(taskCommands.getContainerImage());
                return new TaskRunnerResult<>(0, null);
            }
        };

        AwsCLI.builder()
            .id(IdUtils.create())
            .type(AwsCLI.class.getName())
            .taskRunner(taskRunner)
            .containerImage("{{ image }}")
            .commands(Property.ofValue(List.of("aws --version")))
            .build()
            .run(runContextFactory.of(Map.of("image", "amazon/aws-cli:2.17.0")));

        assertEquals("amazon/aws-cli:2.17.0", received.get());
    }
}
