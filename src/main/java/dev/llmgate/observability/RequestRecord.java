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
        BigDecimal costSavedUsd,
        String escalatedFrom) {

    /** The client let the gateway choose the model. */
    public boolean auto() {
        return requestedModel != null && "auto".equalsIgnoreCase(requestedModel.trim());
    }

    public enum Outcome {
        SUCCESS, ERROR, STREAM_ERROR, CLIENT_DISCONNECT,
        /** Turned away by the gateway itself (rate limit, budget). Not an error of the service. */
        REJECTED;

        public String label() {
            return name().toLowerCase();
        }
    }

    public boolean cacheHit() {
        return cache != null && cache.startsWith("hit-");
    }
}
