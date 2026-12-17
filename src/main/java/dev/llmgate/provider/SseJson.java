package dev.llmgate.provider;

import org.springframework.http.HttpStatus;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Parses the JSON in one streamed event, turning an in-stream {"error": ...} into a ProviderException. */
public final class SseJson {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private SseJson() {
    }

    public static <T> T parse(String provider, String json, Class<T> type) {
        JsonNode node = MAPPER.readTree(json);
        JsonNode error = node.get("error");
        if (error != null && !error.isNull()) {
            // Providers report failures that happen after the stream started as an event, not an HTTP status.
            String message = error.isObject() && error.has("message") ? error.get("message").asString() : error.toString();
            throw new ProviderException(provider, HttpStatus.BAD_GATEWAY, 0,
                    provider + " failed mid-stream: " + message, null);
        }
        return MAPPER.treeToValue(node, type);
    }
}
