package dev.llmgate.provider;

import org.springframework.http.HttpStatus;

/**
 * A provider call (or the choice of provider) failed.
 * {@code status} is what the gateway returns to its client; {@code upstreamStatus} is what the
 * provider itself returned (0 if it never answered). Phase 4 uses upstreamStatus to decide on retries.
 */
public class ProviderException extends RuntimeException {

    private final String provider;
    private final HttpStatus status;
    private final int upstreamStatus;
    private final boolean circuitOpen;

    public ProviderException(String provider, HttpStatus status, int upstreamStatus, String message, Throwable cause) {
        this(provider, status, upstreamStatus, message, cause, false);
    }

    private ProviderException(String provider, HttpStatus status, int upstreamStatus, String message, Throwable cause,
            boolean circuitOpen) {
        super(message, cause);
        this.provider = provider;
        this.status = status;
        this.upstreamStatus = upstreamStatus;
        this.circuitOpen = circuitOpen;
    }

    /** The gateway refused to call this deployment because its circuit breaker is open. */
    public static ProviderException circuitOpen(String provider, String deployment) {
        return new ProviderException(provider, HttpStatus.SERVICE_UNAVAILABLE, 0,
                "Circuit open for " + deployment + ": it failed repeatedly, so the gateway is not calling it for now",
                null, true);
    }

    public ProviderException(String provider, HttpStatus status, String message) {
        this(provider, status, 0, message, null);
    }

    public String provider() {
        return provider;
    }

    public HttpStatus status() {
        return status;
    }

    public int upstreamStatus() {
        return upstreamStatus;
    }

    public boolean isCircuitOpen() {
        return circuitOpen;
    }

    // ---- How the gateway reacts to a failure (Phase 4) ----

    /** 400: the request itself is wrong. Another try or another provider would fail the same way. */
    public boolean isClientError() {
        return status == HttpStatus.BAD_REQUEST;
    }

    /**
     * Worth retrying on the same provider after a short wait: the provider erred (5xx), timed out,
     * couldn't be reached, or broke off mid-stream. Not 429: retrying a rate limit straight away only
     * makes it worse, so a 429 goes to the fallback instead.
     */
    public boolean isTransient() {
        if (circuitOpen) {
            return false;
        }
        return upstreamStatus >= 500
                || status == HttpStatus.GATEWAY_TIMEOUT
                || (upstreamStatus == 0 && status == HttpStatus.BAD_GATEWAY);
    }

    /** Worth trying the next model in the fallback chain: anything except a bad request. */
    public boolean isFailoverable() {
        return !isClientError();
    }

    /** The "type" word OpenAI uses for this kind of error, so SDKs raise the right exception class. */
    public String openAiType() {
        return switch (status) {
            case NOT_FOUND, BAD_REQUEST -> "invalid_request_error";
            case TOO_MANY_REQUESTS -> "rate_limit_error";
            default -> "api_error";
        };
    }

    /** OpenAI-style error "code"; also what request_log.error_code stores. */
    public String openAiCode() {
        return switch (status) {
            case NOT_FOUND -> "model_not_found";
            case BAD_REQUEST -> "invalid_request";
            case TOO_MANY_REQUESTS -> "rate_limit_exceeded";
            case SERVICE_UNAVAILABLE -> "provider_unavailable";
            case GATEWAY_TIMEOUT -> "provider_timeout";
            default -> "provider_error";
        };
    }
}
