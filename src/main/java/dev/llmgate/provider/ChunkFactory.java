package dev.llmgate.provider;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.Usage;

/** Builds the chunks of one stream with a shared id, timestamp and model, for providers that aren't OpenAI-shaped. */
public final class ChunkFactory {

    private final String id = "chatcmpl-" + UUID.randomUUID().toString().replace("-", "");
    private final long created = Instant.now().getEpochSecond();
    private final String model;

    public ChunkFactory(String model) {
        this.model = model;
    }

    public ChatCompletionChunk role() {
        return choice(new ChatCompletionChunk.Delta("assistant", ""), null);
    }

    public ChatCompletionChunk content(String text) {
        return choice(new ChatCompletionChunk.Delta(null, text), null);
    }

    public ChatCompletionChunk finish(String reason) {
        return choice(new ChatCompletionChunk.Delta(null, null), reason);
    }

    public ChatCompletionChunk usage(Usage usage) {
        return new ChatCompletionChunk(id, "chat.completion.chunk", created, model, List.of(), usage);
    }

    private ChatCompletionChunk choice(ChatCompletionChunk.Delta delta, String finishReason) {
        return new ChatCompletionChunk(id, "chat.completion.chunk", created, model,
                List.of(new ChatCompletionChunk.Choice(0, delta, finishReason)), null);
    }
}
