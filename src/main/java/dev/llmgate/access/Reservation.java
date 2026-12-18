package dev.llmgate.access;

import java.time.YearMonth;

/** Estimated tokens and cost taken from a key before a model call; {@link UsageLimiter#settle} corrects them after. */
public record Reservation(String id, ApiKey key, YearMonth month, int promptTokens, long tokens, long holdNanoUsd, Limits limits) {
}
