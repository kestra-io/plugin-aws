package io.kestra.plugin.aws.sns;

import java.io.FileOutputStream;
import java.io.OutputStream;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@KestraTest
class RenderOnceTest {
    private static final String EXPRESSION = "{{ 7 * 7 }}";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void recordsReadFromFileAreKeptAsText() throws Exception {
        var runContext = context();

        assertThat(send(runContext, store(runContext, message(EXPRESSION))), contains(expected(EXPRESSION)));
    }

    @Test
    void inlineMapIsRenderedOnce() throws Exception {
        assertThat(send(context(), message("{{ vars.value }}")), contains(expected(EXPRESSION)));
    }

    @Test
    void inlineListOfMapsIsRenderedOnce() throws Exception {
        assertThat(
            send(context(), List.of(message("{{ vars.value }}"), message("{{ 1 + 1 }}"))),
            contains(expected(EXPRESSION), expected("2"))
        );
    }

    private static Map<String, Object> message(String value) {
        var message = new LinkedHashMap<String, Object>();
        message.put("data", value);
        message.put("groupId", value);
        message.put("deduplicationId", value);
        message.put("subject", value);
        message.put("phoneNumber", value);
        message.put("structure", value);
        return message;
    }

    private static String expected(String value) {
        return String.join("|", value, value, value, value, value, value);
    }

    private List<String> send(RunContext runContext, Object from) throws Exception {
        var task = spy(
            Publish.builder()
                .id(IdUtils.create())
                .type(Publish.class.getName())
                .region(Property.ofValue("us-east-1"))
                .accessKeyId(Property.ofValue("test"))
                .secretKeyId(Property.ofValue("test"))
                .topicArn(Property.ofValue("arn:aws:sns:us-east-1:000000000000:topic"))
                .from(from)
                .build()
        );
        var client = mock(SnsClient.class);
        doReturn(client).when(task).client(any());

        task.run(runContext);

        var captor = ArgumentCaptor.forClass(PublishRequest.class);
        verify(client, atLeastOnce()).publish(captor.capture());
        return captor.getAllValues().stream()
            .map(
                request -> String.join(
                    "|", request.message(), request.messageGroupId(), request.messageDeduplicationId(), request.subject(), request.phoneNumber(),
                    request.messageStructure()
                )
            )
            .toList();
    }

    private RunContext context() {
        return runContextFactory.of(Map.of("vars", Map.of("value", EXPRESSION)));
    }

    private static String store(RunContext runContext, Object record) throws Exception {
        var file = runContext.workingDir().createTempFile(".ion").toFile();
        try (OutputStream output = new FileOutputStream(file)) {
            FileSerde.write(output, record);
        }
        return runContext.storage().putFile(file).toString();
    }
}
