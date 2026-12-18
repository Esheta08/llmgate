package dev.llmgate.access;

import org.springframework.http.HttpHeaders;

/** What a key has left, for OpenAI's x-ratelimit-* response headers. Null = no such limit, or not checked. */
public record Limits(Integer requests, Long requestsLeft, Integer tokens, Long tokensLeft) {

    public static final Limits NONE = new Limits(null, null, null, null);

    public Limits withTokens(Integer limit, Long left) {
        return new Limits(requests, requestsLeft, limit, left);
    }

    public void writeTo(HttpHeaders h) {
        set(h, "x-ratelimit-limit-requests", requestsLeft == null ? null : requests);
        set(h, "x-ratelimit-remaining-requests", requestsLeft);
        set(h, "x-ratelimit-limit-tokens", tokensLeft == null ? null : tokens);
        set(h, "x-ratelimit-remaining-tokens", tokensLeft);
    }

    private static void set(HttpHeaders h, String name, Number value) {
        if (value != null) {
            h.set(name, value.toString());
        }
    }
}
