package dev.llmgate.api.dto;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/** A non-streaming chat completion, shaped exactly like OpenAI's so existing SDKs can parse it. */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ChatCompletionResponse(
        String id,
        String object,
        long created,
        String model,
        List<Choice> choices,
        Usage usage) {

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Choice(int index, ChatMessage message, @JsonProperty("finish_reason") String finishReason) {
    }

    public static ChatCompletionResponse of(String model, String content, String finishReason, Usage usage) {
        return new ChatCompletionResponse(
                "chatcmpl-" + UUID.randomUUID().toString().replace("-", ""),
                "chat.completion",
                Instant.now().getEpochSecond(),
                model,
                List.of(new Choice(0, new ChatMessage("assistant", content), finishReason)),
                usage);
    }
}
