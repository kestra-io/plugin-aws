package io.kestra.plugin.aws.kinesis;

import java.io.BufferedInputStream;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.PutRecordsRequest;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResponse;
import software.amazon.awssdk.services.kinesis.model.PutRecordsResultEntry;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;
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

        assertThat(send(runContext, store(runContext, record(EXPRESSION))), contains(expected(EXPRESSION)));
    }

    @Test
    void inlineListOfMapsIsRenderedOnce() throws Exception {
        assertThat(
            send(context(), List.of(record("{{ vars.value }}"), record("{{ 1 + 1 }}"))),
            contains(expected(EXPRESSION), expected("2"))
        );
    }

    @Test
    void outputKeepsInlineRecordsAsWritten() throws Exception {
        var runContext = context();

        assertThat(send(runContext, List.of(record("{{ vars.value }}"))), contains(expected(EXPRESSION)));

        var written = readOutput(runContext).getFirst().getRecord();
        assertThat(written.getData(), is("{{ vars.value }}"));
        assertThat(written.getPartitionKey(), is("{{ vars.value }}"));
        assertThat(written.getExplicitHashKey(), is("{{ vars.value }}"));
    }

    // records are sent in requests of 500, so the first request is gone when record 550 is rendered
    @Test
    void renderingErrorKeepsTheRecordsSentBeforeIt() throws Exception {
        var runContext = context();
        var records = new ArrayList<>(Collections.nCopies(600, record("{{ vars.value }}")));
        records.set(550, record("{{ missing }}"));

        var exception = assertThrows(RunnableTaskException.class, () -> send(runContext, records));

        var output = (PutRecords.Output) exception.getOutput();
        assertThat(output.getRecordCount(), is(500));
        outputUri = output.getUri();
        var written = readOutput(runContext);
        assertThat(written, hasSize(500));
        assertThat(written.getFirst().getRecord().getData(), is("{{ vars.value }}"));
    }

    private static Map<String, Object> record(String value) {
        var record = new LinkedHashMap<String, Object>();
        record.put("data", value);
        record.put("partitionKey", value);
        record.put("explicitHashKey", value);
        return record;
    }

    private static String expected(String value) {
        return String.join("|", value, value, value);
    }

    private List<String> send(RunContext runContext, Object records) throws Exception {
        var task = spy(
            PutRecords.builder()
                .id(IdUtils.create())
                .type(PutRecords.class.getName())
                .region(Property.ofValue("us-east-1"))
                .accessKeyId(Property.ofValue("test"))
                .secretKeyId(Property.ofValue("test"))
                .streamName(Property.ofValue("stream"))
                .records(records)
                .build()
        );
        var client = mock(KinesisClient.class);
        doReturn(client).when(task).client(any());
        when(client.putRecords(any(PutRecordsRequest.class))).thenAnswer(
            invocation -> PutRecordsResponse.builder()
                .records(
                    invocation.<PutRecordsRequest> getArgument(0).records().stream()
                        .map(entry -> PutRecordsResultEntry.builder().sequenceNumber("1").shardId("shard").build())
                        .toList()
                )
                .build()
        );

        outputUri = task.run(runContext).getUri();

        var captor = ArgumentCaptor.forClass(PutRecordsRequest.class);
        verify(client).putRecords(captor.capture());
        return captor.getValue().records().stream()
            .map(entry -> String.join("|", entry.data().asUtf8String(), entry.partitionKey(), entry.explicitHashKey()))
            .toList();
    }

    private List<PutRecords.OutputEntry> readOutput(RunContext runContext) throws Exception {
        try (var input = new BufferedInputStream(runContext.storage().getFile(outputUri), FileSerde.BUFFER_SIZE)) {
            return FileSerde.readAll(input, PutRecords.OutputEntry.class).collectList().block();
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
