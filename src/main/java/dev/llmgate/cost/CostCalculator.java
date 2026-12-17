package dev.llmgate.cost;

import org.springframework.stereotype.Component;

import dev.llmgate.api.dto.Usage;
import dev.llmgate.config.GatewayProperties;

/** Turns token counts into money, using the catalog's per-million-token prices. */
@Component
public class CostCalculator {

    private static final double PER_MILLION = 1_000_000.0;

    private final double usdToInr;

    public CostCalculator(GatewayProperties props) {
        this.usdToInr = props.usdToInr();
    }

    /** USD cost of one call, or null when the model has no price in the catalog. */
    public Double costUsd(GatewayProperties.ModelEntry pricing, Usage usage) {
        if (pricing == null || usage == null) {
            return null;
        }
        return usage.promptTokens() * pricing.inputUsdPerMtok() / PER_MILLION
                + usage.completionTokens() * pricing.outputUsdPerMtok() / PER_MILLION;
    }

    public double toInr(double usd) {
        return usd * usdToInr;
    }
}
