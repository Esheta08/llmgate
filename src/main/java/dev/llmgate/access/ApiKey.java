package dev.llmgate.access;

import java.math.BigDecimal;
import java.time.Instant;

/** One client of the gateway and its limits (null = no limit). Holds no secret: the key itself is never kept. */
public record ApiKey(String id, String name, String prefix, Integer rpm, Integer tpm, BigDecimal monthlyBudgetUsd,
        Instant createdAt, Instant revokedAt) {

    /** Where the security filter leaves the caller for the controllers. */
    public static final String ATTRIBUTE = "llmgate.apiKey";
}
