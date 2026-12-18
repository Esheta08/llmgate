package dev.llmgate.api.dto;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * One streamed piece of an answer, OpenAI's "chat.completion.chunk".
 * A stream is: a chunk with delta.role, chunks with delta.content, a chunk with finish_reason,
 * and (if the client asked) a last chunk with empty choices and the usage.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonIgnoreProperties(ignoreUnknown = true)
public record ChatCompletionChunk(
        String id,
        String object,
        long created,
        String model,
        List<Choice> choices,
        Usage usage) {

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Choice(
            int index,
            Delta delta,
            // OpenAI sends "finish_reason": null on every chunk but the last; some clients expect the key.
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("finish_reason") String finishReason) {
    }

    /** Only the fields that changed. Provider extras (e.g. Groq's "reasoning") are dropped. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Delta(String role, String content) {
    }

    /** True if this chunk carries something a client can see: a role, some text, or a finish reason. */
    public boolean hasVisibleChange() {
        if (choices == null) {
            return false;
        }
        return choices.stream().anyMatch(c -> c.finishReason() != null
                || (c.delta() != null && (c.delta().role() != null
                        || (c.delta().content() != null && !c.delta().content().isEmpty()))));
    }

    /** Some answer text, or a finish reason: the client would see the answer progress. */
    public boolean hasContentOrFinish() {
        return choices != null && choices.stream().anyMatch(c -> c.finishReason() != null
                || (c.delta() != null && c.delta().content() != null && !c.delta().content().isEmpty()));
    }

    /** Ended by the token limit, with no text in this chunk. */
    public boolean isCutOffWithoutText() {
        return choices != null && !choices.isEmpty() && choices.stream().allMatch(c -> "length".equals(c.finishReason())
                && (c.delta() == null || c.delta().content() == null || c.delta().content().isBlank()));
    }

    public ChatCompletionChunk withoutUsage() {
        return usage == null ? this : new ChatCompletionChunk(id, object, created, model, choices, null);
    }
}
