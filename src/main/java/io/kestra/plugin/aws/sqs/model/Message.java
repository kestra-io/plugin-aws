package io.kestra.plugin.aws.sqs.model;

import com.fasterxml.jackson.core.JsonProcessingException;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.serializers.JacksonMapper;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.jackson.Jacksonized;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

@Getter
@Builder
@Jacksonized
public class Message implements io.kestra.core.models.tasks.Output {
    @Schema(
        title = "The message data",
        description = """
            Accepts a string (e.g. "{{ inputs.payload }}") or a structured value \
            (map, list) that is serialized to JSON before sending. \
            Expressions written in the flow are rendered once; messages read from a file are sent as stored.\
            """
    )
    @PluginProperty(group = "main")
    @NotNull
    private Object data;

    @Schema(title = "The message group ID")
    @PluginProperty(dynamic = true, group = "advanced")
    private String groupId;

    @Schema(title = "The message deduplication ID")
    @PluginProperty(dynamic = true, group = "advanced")
    private String deduplicationId;

    @Schema(title = "The message delay in seconds")
    @PluginProperty(group = "advanced")
    private Integer delaySeconds;

    // Values are not rendered here: Data already renders inline messages, records read from a file are kept as is
    public SendMessageRequest to(SendMessageRequest.Builder builder) throws JsonProcessingException {
        return builder
            .messageBody(toMessageBody())
            .messageGroupId(groupId)
            .messageDeduplicationId(deduplicationId)
            .delaySeconds(delaySeconds)
            .build();
    }

    public SendMessageBatchRequestEntry toBatchEntry(String id) throws JsonProcessingException {
        return SendMessageBatchRequestEntry.builder()
            .id(id)
            .messageBody(toMessageBody())
            .messageGroupId(groupId)
            .messageDeduplicationId(deduplicationId)
            .delaySeconds(delaySeconds)
            .build();
    }

    private String toMessageBody() throws JsonProcessingException {
        if (data instanceof String s) {
            return s;
        }
        return JacksonMapper.ofJson(false).writeValueAsString(data);
    }
}
