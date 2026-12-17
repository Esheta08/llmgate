package dev.llmgate.observability;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Everything the gateway knows about one finished request. Becomes one request_log row and metric updates. */
public record RequestRecord(
        UUID id,
        Instant createdAt,
        String apiKeyId,
        String requestedModel,
        String modelId,
        boolean catalogModel,
        String provider,
        String upstreamModel,
        boolean stream,
        Outcome outcome,
        int httpStatus,
        String errorCode,
        String errorMessage,
        String finishReason,
        Integer promptTokens,
        Integer completionTokens,
        BigDecimal costUsd,
        long latencyMs,
        Long ttftMs,
        String cache,
        int attempts,
        String fallbackFrom,
        String attemptDetail,
        Double cacheSimilarity,
        BigDecimal costSavedUsd) {

    public enum Outcome {
        SUCCESS, ERROR, STREAM_ERROR, CLIENT_DISCONNECT;

        public String label() {
            return name().toLowerCase();
        }
    }

    public boolean cacheHit() {
        return cache != null && cache.startsWith("hit-");
    }
}
