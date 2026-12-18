package dev.llmgate.access;

import org.springframework.http.HttpStatus;

import dev.llmgate.provider.ProviderException;

/** The gateway itself turned a request away: rate limit, budget, or a model this key can't use. */
public final class AccessException extends ProviderException {

    private final String type;
    private final String code;
    private final Long retryAfterMs;
    private final transient Limits limits;

    private AccessException(HttpStatus status, String type, String code, String message, Long retryAfterMs, Limits limits) {
        super("gateway", status, message);
        this.type = type;
        this.code = code;
        this.retryAfterMs = retryAfterMs;
        this.limits = limits;
    }

    static AccessException rateLimited(String what, int limit, long retryAfterMs, Limits limits) {
        return new AccessException(HttpStatus.TOO_MANY_REQUESTS, "rate_limit_error", "rate_limit_exceeded",
                "Rate limit reached for this API key: " + limit + " " + what + " per minute. Try again in "
                        + seconds(retryAfterMs) + " s.", retryAfterMs, limits);
    }

    /** OpenAI's words for "out of money". Waiting a few seconds won't help, so no Retry-After. */
    static AccessException overBudget(ApiKey key) {
        return new AccessException(HttpStatus.TOO_MANY_REQUESTS, "insufficient_quota", "insufficient_quota",
                "This API key's monthly budget of $" + key.monthlyBudgetUsd().stripTrailingZeros().toPlainString()
                        + " doesn't cover this request. Free local models still work; the budget resets on the 1st (UTC).",
                null, Limits.NONE);
    }

    static AccessException unpriced(String model) {
        return new AccessException(HttpStatus.FORBIDDEN, "invalid_request_error", "model_not_allowed",
                "'" + model + "' has no price in the catalog, so a key with a budget can't use it.", null, Limits.NONE);
    }

    static AccessException budgetUnknown() {
        return new AccessException(HttpStatus.SERVICE_UNAVAILABLE, "api_error", "budget_unavailable",
                "The gateway can't check this API key's budget right now.", 5000L, Limits.NONE);
    }

    static long seconds(long ms) {
        return Math.max(1, (ms + 999) / 1000);
    }

    @Override
    public String openAiType() {
        return type;
    }

    @Override
    public String openAiCode() {
        return code;
    }

    /** Whole seconds, rounded up; null if waiting doesn't help. */
    public Long retryAfterSeconds() {
        return retryAfterMs == null ? null : seconds(retryAfterMs);
    }

    public Limits limits() {
        return limits;
    }
}
