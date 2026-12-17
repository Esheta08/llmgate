package dev.llmgate.routing;

import dev.llmgate.config.GatewayProperties;
import dev.llmgate.provider.ProviderAdapter;

/**
 * Where one request goes: which adapter, which model id the provider expects, and its price.
 * {@code pricing} is null for "provider/model" pass-through models not in the catalog (cost unknown).
 */
public record ModelRoute(String modelId, ProviderAdapter provider, String upstreamModel,
        GatewayProperties.ModelEntry pricing) {
}
