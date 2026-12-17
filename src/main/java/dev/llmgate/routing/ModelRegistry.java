package dev.llmgate.routing;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

import dev.llmgate.config.GatewayProperties;
import dev.llmgate.provider.ProviderAdapter;
import dev.llmgate.provider.ProviderException;

/**
 * Resolves the "model" a client asked for into a {@link ModelRoute}. Accepted forms, in order:
 * <ol>
 * <li>empty: the configured default model</li>
 * <li>a catalog id, e.g. {@code gemini-flash}</li>
 * <li>a provider's own id that the catalog maps, e.g. {@code openai/gpt-oss-20b}</li>
 * <li>{@code <provider>/<model>} for anything else that provider has, e.g. {@code ollama/llama3.2:3b}</li>
 * </ol>
 * Phase 6 replaces the fixed choice here with smart routing (model "auto").
 */
@Component
public class ModelRegistry {

    private final String defaultModel;
    private final Map<String, ProviderAdapter> providers;
    private final Map<String, GatewayProperties.ModelEntry> byId = new LinkedHashMap<>();
    private final Map<String, GatewayProperties.ModelEntry> byUpstream = new LinkedHashMap<>();

    public ModelRegistry(GatewayProperties props, List<ProviderAdapter> adapters) {
        this.defaultModel = props.defaultModel();
        this.providers = adapters.stream().collect(Collectors.toMap(ProviderAdapter::name, Function.identity()));
        for (GatewayProperties.ModelEntry m : props.models()) {
            // Fail at startup, not on the first request, if the catalog points at a provider that doesn't exist.
            if (!providers.containsKey(m.provider())) {
                throw new IllegalStateException("Model '" + m.id() + "' uses unknown provider '" + m.provider()
                        + "'. Known: " + providers.keySet());
            }
            if (byId.put(m.id(), m) != null) {
                throw new IllegalStateException("Model id '" + m.id() + "' is listed twice");
            }
            byUpstream.putIfAbsent(m.upstreamModel(), m);
        }
        for (GatewayProperties.ModelEntry m : props.models()) {
            for (String f : m.fallbacks()) {
                if (!byId.containsKey(f) || f.equals(m.id())) {
                    throw new IllegalStateException("Model '" + m.id() + "' has invalid fallback '" + f
                            + "': it must be another catalog id. Known: " + byId.keySet());
                }
            }
        }
    }

    /**
     * The model to use and the fallbacks to try after it, skipping any whose provider has no API key.
     * Pass-through models ({@code provider/model}) get no fallbacks: the client chose a specific provider.
     *
     * @param withFallbacks false when the client opted out (header {@code X-LLMGate-Fallback: off})
     */
    public List<ModelRoute> resolveChain(String requested, boolean withFallbacks) {
        String model = requested == null || requested.isBlank() ? defaultModel : requested.trim();
        GatewayProperties.ModelEntry entry = byId.containsKey(model) ? byId.get(model) : byUpstream.get(model);
        if (entry == null || !withFallbacks || entry.fallbacks().isEmpty()) {
            return List.of(resolve(requested));
        }
        List<ModelRoute> chain = new java.util.ArrayList<>();
        for (String id : java.util.stream.Stream.concat(java.util.stream.Stream.of(entry.id()), entry.fallbacks().stream()).toList()) {
            GatewayProperties.ModelEntry e = byId.get(id);
            ProviderAdapter provider = providers.get(e.provider());
            if (provider.isConfigured()) {
                chain.add(new ModelRoute(e.id(), provider, e.upstreamModel(), e));
            }
        }
        if (chain.isEmpty()) {
            return List.of(resolve(requested)); // throws the "no API key" error for the primary
        }
        return List.copyOf(chain);
    }

    public ModelRoute resolve(String requested) {
        String model = requested == null || requested.isBlank() ? defaultModel : requested.trim();

        GatewayProperties.ModelEntry entry = byId.containsKey(model) ? byId.get(model) : byUpstream.get(model);
        if (entry != null) {
            return route(entry.id(), entry.provider(), entry.upstreamModel(), entry);
        }

        int slash = model.indexOf('/');
        if (slash > 0 && providers.containsKey(model.substring(0, slash))) {
            String upstream = model.substring(slash + 1);
            // Use the catalog's price if this provider/model pair is in it.
            GatewayProperties.ModelEntry priced = byUpstream.get(upstream);
            if (priced != null && !priced.provider().equals(model.substring(0, slash))) {
                priced = null;
            }
            return route(model, model.substring(0, slash), upstream, priced);
        }

        throw new ProviderException("gateway", HttpStatus.NOT_FOUND,
                "Unknown model '" + model + "'. GET /v1/models lists the available ones, "
                        + "or use <provider>/<model> with a provider from " + providers.keySet());
    }

    /** Catalog entries whose provider is usable right now (has its API key). */
    public List<GatewayProperties.ModelEntry> availableModels() {
        return byId.values().stream().filter(m -> providers.get(m.provider()).isConfigured()).toList();
    }

    private ModelRoute route(String id, String providerName, String upstream, GatewayProperties.ModelEntry pricing) {
        ProviderAdapter provider = providers.get(providerName);
        if (!provider.isConfigured()) {
            throw new ProviderException(providerName, HttpStatus.SERVICE_UNAVAILABLE,
                    "Provider '" + providerName + "' has no API key; set " + providerName.toUpperCase() + "_API_KEY");
        }
        return new ModelRoute(id, provider, upstream, pricing);
    }
}
