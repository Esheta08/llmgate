package dev.llmgate.cache;

/** Per-request cache behaviour, from the {@code X-LLMGate-Cache} request header. */
public enum CacheMode {
    /** Default: exact lookup, then semantic lookup; store the answer on a miss. */
    ON,
    /** Exact matches only: for clients that want no "close enough" answers. */
    EXACT,
    /** Skip lookups but store the fresh answer, replacing a stale or bad cached one. */
    REFRESH,
    /** No lookups, nothing stored. */
    OFF;

    public static CacheMode fromHeader(String header) {
        if (header == null || header.isBlank()) {
            return ON;
        }
        return switch (header.trim().toLowerCase()) {
            case "off", "no-store", "bypass" -> OFF;
            case "exact" -> EXACT;
            case "refresh" -> REFRESH;
            default -> ON;
        };
    }
}
