package io.kestra.plugin.aws.eventbridge.model;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.serializers.JacksonMapper;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.extern.jackson.Jacksonized;
import software.amazon.awssdk.services.eventbridge.model.PutEventsRequestEntry;

@Getter
@Builder
@EqualsAndHashCode
@Jacksonized
public class Entry {
    private static final ObjectMapper OBJECT_MAPPER = JacksonMapper.ofJson();

    @Schema(
        title = "Event bus",
        description = "Name or ARN of the event bus that receives the event."
    )
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    @JsonAlias("EventBusName")
    private String eventBusName;

    @Schema(
        title = "Source",
        description = "Event source identifier, typically a domain or app name."
    )
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    @JsonAlias("Source")
    private String source;

    @Schema(
        title = "Detail type",
        description = "Classifier used by rules to interpret the detail payload."
    )
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    @JsonAlias("DetailType")
    private String detailType;

    @Schema(
        title = "Detail payload",
        description = "Event detail as JSON string or map; a map is serialized to JSON."
    )
    @PluginProperty(dynamic = true, group = "advanced")
    @JsonAlias("Detail")
    private Object detail;

    @Schema(
        title = "Resources",
        description = "Optional list of ARNs the event primarily concerns."
    )
    @PluginProperty(dynamic = true, group = "advanced")
    @JsonAlias("Resources")
    private List<String> resources;

    // Values are not rendered here: PutEvents renders inline entries, entries read from a file are kept as is
    public PutEventsRequestEntry toRequestEntry() throws JsonProcessingException {
        return PutEventsRequestEntry.builder()
            .eventBusName(eventBusName)
            .source(source)
            .detailType(detailType)
            .detail(jsonValue(detail))
            .resources(resources)
            .build();
    }

    private String jsonValue(Object event) throws JsonProcessingException {
        if (event instanceof String string) {
            return string;
        } else if (event instanceof Map) {
            return OBJECT_MAPPER.writeValueAsString(event);
        }

        throw new IllegalArgumentException("Invalid event type '" + event.getClass() + "'");
    }
}
