package io.kestra.plugin.aws.eventbridge;

import java.io.BufferedInputStream;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import software.amazon.awssdk.services.eventbridge.EventBridgeClient;
import software.amazon.awssdk.services.eventbridge.model.PutEventsRequest;
import software.amazon.awssdk.services.eventbridge.model.PutEventsResponse;
import software.amazon.awssdk.services.eventbridge.model.PutEventsResultEntry;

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

    private URI outputUri;

    @Test
    void recordsReadFromFileAreKeptAsText() throws Exception {
        var runContext = context();

        assertThat(send(runContext, store(runContext, entry(EXPRESSION))), contains(expected(EXPRESSION)));
    }

    @Test
    void inlineListOfMapsIsRenderedOnce() throws Exception {
        assertThat(
            send(context(), List.of(entry("{{ vars.value }}"), entry("{{ 1 + 1 }}"))),
            contains(expected(EXPRESSION), expected("2"))
        );
    }

    @Test
    void inlineStringDetailIsRenderedOnce() throws Exception {
        var entry = entry("{{ vars.value }}");
        entry.put("detail", "{{ vars.value }}");

        assertThat(send(context(), List.of(entry)), contains(String.join("|", EXPRESSION, EXPRESSION, EXPRESSION, EXPRESSION, EXPRESSION)));
    }

    @Test
    void outputKeepsInlineEntriesAsWritten() throws Exception {
        var runContext = context();

        assertThat(send(runContext, List.of(entry("{{ vars.value }}"))), contains(expected(EXPRESSION)));

        var written = readOutput(runContext).getFirst().getEntry();
        assertThat(written.getEventBusName(), is("{{ vars.value }}"));
        assertThat(written.getSource(), is("{{ vars.value }}"));
        assertThat(written.getDetailType(), is("{{ vars.value }}"));
        assertThat(written.getDetail(), is(Map.of("key", "{{ vars.value }}")));
        assertThat(written.getResources(), contains("{{ vars.value }}"));
    }

    private static Map<String, Object> entry(String value) {
        var entry = new LinkedHashMap<String, Object>();
        entry.put("eventBusName", value);
        entry.put("source", value);
        entry.put("detailType", value);
        entry.put("detail", Map.of("key", value));
        entry.put("resources", List.of(value));
        return entry;
    }

    private static String expected(String value) {
        return String.join("|", value, value, value, "{\"key\":\"" + value + "\"}", value);
    }

    private List<String> send(RunContext runContext, Object entries) throws Exception {
        var task = spy(
            PutEvents.builder()
                .id(IdUtils.create())
                .type(PutEvents.class.getName())
                .region(Property.ofValue("us-east-1"))
                .accessKeyId(Property.ofValue("test"))
                .secretKeyId(Property.ofValue("test"))
                .entries(entries)
                .build()
        );
        var client = mock(EventBridgeClient.class);
        doReturn(client).when(task).client(any());
        when(client.putEvents(any(PutEventsRequest.class))).thenReturn(
            PutEventsResponse.builder()
                .entries(List.of(PutEventsResultEntry.builder().eventId("id").build()))
                .failedEntryCount(0)
                .build()
        );

        outputUri = task.run(runContext).getUri();

        var captor = ArgumentCaptor.forClass(PutEventsRequest.class);
        verify(client).putEvents(captor.capture());
        return captor.getValue().entries().stream()
            .map(
                entry -> String.join(
                    "|", entry.eventBusName(), entry.source(), entry.detailType(), entry.detail(), String.join(",", entry.resources())
                )
            )
            .toList();
    }

    private List<PutEvents.OutputEntry> readOutput(RunContext runContext) throws Exception {
        try (var input = new BufferedInputStream(runContext.storage().getFile(outputUri), FileSerde.BUFFER_SIZE)) {
            return FileSerde.readAll(input, PutEvents.OutputEntry.class).collectList().block();
        }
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
