package dev.llmgate.chaos;

/**
 * A failure to inject into one provider's calls. All fields optional.
 *
 * @param errorRate         0..1: share of calls that fail straight away with {@code status}
 * @param status            HTTP status the fake failure pretends the provider returned (default 503)
 * @param latencyMs         extra delay before every call (a delay past the provider timeout = a hang)
 * @param streamErrorRate   0..1: share of streams that break off partway
 * @param streamErrorAfter  how many chunks get through before the break (1 = before the first token)
 */
public record Fault(Double errorRate, Integer status, Long latencyMs, Double streamErrorRate, Integer streamErrorAfter) {

    public double errorRateOrZero() {
        return errorRate == null ? 0 : errorRate;
    }

    public int statusOrDefault() {
        return status == null ? 503 : status;
    }

    public long latencyOrZero() {
        return latencyMs == null ? 0 : latencyMs;
    }

    public double streamErrorRateOrZero() {
        return streamErrorRate == null ? 0 : streamErrorRate;
    }

    public int streamErrorAfterOrDefault() {
        return streamErrorAfter == null ? 3 : streamErrorAfter;
    }
}
