package dev.llmgate.api.dto;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;

/**
 * The body of POST /v1/chat/completions, in the OpenAI format.
 * Only the fields the gateway uses are mapped; unknown fields are ignored so any OpenAI client works.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public record ChatCompletionRequest(
        String model,
        @NotEmpty List<@Valid ChatMessage> messages,
        Double temperature,
        @JsonProperty("top_p") Double topP,
        @JsonProperty("max_tokens") Integer maxTokens,
        Boolean stream,
        @JsonProperty("stream_options") StreamOptions streamOptions) {

    /** OpenAI's stream_options: include_usage=true asks for a final chunk with token counts. */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record StreamOptions(@JsonProperty("include_usage") Boolean includeUsage) {
    }

    /**
     * Copy to send upstream: the provider's model id, and the streaming flag the adapter needs.
     * When streaming, always ask for usage: the gateway needs token counts for cost even if the client didn't ask.
     */
    public ChatCompletionRequest forUpstream(String upstreamModel, boolean streaming) {
        return new ChatCompletionRequest(upstreamModel, messages, temperature, topP, maxTokens, streaming,
                streaming ? new StreamOptions(true) : null);
    }

    public boolean isStream() {
        return Boolean.TRUE.equals(stream);
    }

    public boolean wantsUsageInStream() {
        return streamOptions != null && Boolean.TRUE.equals(streamOptions.includeUsage());
    }
}
