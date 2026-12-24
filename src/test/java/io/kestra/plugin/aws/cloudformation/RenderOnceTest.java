package io.kestra.plugin.aws.cloudformation;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;
import software.amazon.awssdk.services.cloudformation.CloudFormationClient;
import software.amazon.awssdk.services.cloudformation.model.CreateStackRequest;
import software.amazon.awssdk.services.cloudformation.model.DescribeStacksRequest;
import software.amazon.awssdk.services.cloudformation.model.DescribeStacksResponse;
import software.amazon.awssdk.services.cloudformation.model.ListStacksRequest;
import software.amazon.awssdk.services.cloudformation.model.ListStacksResponse;
import software.amazon.awssdk.services.cloudformation.model.Parameter;
import software.amazon.awssdk.services.cloudformation.model.Stack;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@KestraTest
class RenderOnceTest {
    private static final String EXPRESSION = "{{ 7 * 7 }}";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void inlineParametersAreRenderedOnce() throws Exception {
        assertParameters("{\"name\":\"{{ vars.value }}\"}");
    }

    @Test
    void parametersFromVariableAreRenderedOnce() throws Exception {
        assertParameters("{{ vars.parameters }}");
    }

    private void assertParameters(String parameters) throws Exception {
        var task = spy(
            Create.builder()
                .id(IdUtils.create())
                .type(Create.class.getName())
                .region(Property.ofValue("us-east-1"))
                .stackName(Property.ofValue("stack"))
                .parameters(Property.ofExpression(parameters))
                .waitForCompletion(Property.ofValue(false))
                .build()
        );
        var client = mock(CloudFormationClient.class);
        doReturn(client).when(task).cfClient(any());
        when(client.listStacks(any(ListStacksRequest.class))).thenReturn(ListStacksResponse.builder().build());
        when(client.describeStacks(any(DescribeStacksRequest.class)))
            .thenReturn(DescribeStacksResponse.builder().stacks(Stack.builder().stackId("id").stackName("stack").build()).build());

        task.run(runContextFactory.of(Map.of("vars", Map.of("value", EXPRESSION, "parameters", Map.of("name", EXPRESSION)))));

        var captor = ArgumentCaptor.forClass(CreateStackRequest.class);
        verify(client).createStack(captor.capture());
        assertThat(captor.getValue().parameters(), contains(Parameter.builder().parameterKey("name").parameterValue(EXPRESSION).build()));
    }
}
