package io.kestra.plugin.aws.sns.model;

import io.kestra.core.models.annotations.PluginProperty;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.jackson.Jacksonized;
import software.amazon.awssdk.services.sns.model.PublishRequest;

@Getter
@Builder
@Jacksonized
public class Message {
    @Schema(title = "The message data")
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    private String data;

    @Schema(title = "The message group ID")
    @PluginProperty(dynamic = true, group = "advanced")
    private String groupId;

    @Schema(title = "The message deduplication ID")
    @PluginProperty(dynamic = true, group = "advanced")
    private String deduplicationId;

    @Schema(title = "The message subject")
    @PluginProperty(dynamic = true, group = "advanced")
    private String subject;

    @Schema(title = "The message phone number")
    @PluginProperty(dynamic = true, group = "advanced")
    private String phoneNumber;

    @Schema(title = "The message structure")
    @PluginProperty(dynamic = true, group = "advanced")
    private String structure;

    // Values are not rendered here: Data already renders inline messages, records read from a file are kept as is
    public PublishRequest to(PublishRequest.Builder builder) {
        return builder
            .message(data)
            .messageGroupId(groupId)
            .messageDeduplicationId(deduplicationId)
            .subject(subject)
            .phoneNumber(phoneNumber)
            .messageStructure(structure)
            .build();
    }
}
