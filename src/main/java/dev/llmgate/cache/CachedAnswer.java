package dev.llmgate.cache;

import dev.llmgate.api.dto.Usage;

/**
 * A stored answer: enough to rebuild a chat completion (or a stream) without calling the model,
 * plus what the original call cost, which is what each later hit saves.
 */
public record CachedAnswer(
        String content,
        String finishReason,
        String modelId,
        String provider,
        String upstreamModel,
        Integer promptTokens,
        Integer completionTokens,
        Double costUsd,
        long createdAtEpochSec) {

    /** The original call's token counts, shown to clients so their own token accounting still works. */
    public Usage usage() {
        return promptTokens == null || completionTokens == null ? null : Usage.of(promptTokens, completionTokens);
    }
}
