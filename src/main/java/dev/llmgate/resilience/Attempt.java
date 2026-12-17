package dev.llmgate.resilience;

import dev.llmgate.routing.ModelRoute;

/** One call to one model during a request. A request with retries or fallbacks has several. */
public record Attempt(ModelRoute route, Result result, String errorCode, long millis) {

    public enum Result {
        SUCCESS, ERROR, CIRCUIT_OPEN;

        public String label() {
            return name().toLowerCase();
        }
    }

    /** Compact form for logs and request_log.attempt_detail, e.g. "gpt-oss-20b:error(rate_limit_exceeded,152ms)". */
    public String describe() {
        return route.modelId() + ":" + result.label()
                + (errorCode == null ? "(" + millis + "ms)" : "(" + errorCode + "," + millis + "ms)");
    }
}
