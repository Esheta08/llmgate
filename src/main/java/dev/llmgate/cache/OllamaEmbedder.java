package dev.llmgate.cache;

import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import dev.llmgate.provider.HttpClients;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import dev.llmgate.config.GatewayProperties;
import reactor.core.publisher.Mono;

/**
 * Embeddings from the local Ollama (POST /api/embed), so the semantic cache costs nothing per request
 * and sends no prompt to a third party just to check the cache. About 30 ms per prompt on a laptop CPU.
 */
@Component
public class OllamaEmbedder implements Embedder {

    @JsonIgnoreProperties(ignoreUnknown = true)
    record EmbedResponse(List<List<Float>> embeddings) {
    }

    private final WebClient client;
    private final GatewayProperties.Cache.Semantic config;

    public OllamaEmbedder(GatewayProperties props) {
        this.client = HttpClients.builder().baseUrl(props.provider("ollama").baseUrl()).build();
        this.config = props.cache().semantic();
    }

    @Override
    public String model() {
        return config.embeddingModel();
    }

    @Override
    public Mono<float[]> embed(String text) {
        return client.post().uri("/api/embed")
                // keep_alive: keep the model loaded, or the first lookup after 5 idle minutes pays a ~300 ms load.
                .bodyValue(Map.of("model", config.embeddingModel(), "input", config.queryPrefix() + text,
                        "keep_alive", "60m"))
                .retrieve()
                .bodyToMono(EmbedResponse.class)
                .timeout(config.embedTimeout())
                .map(r -> {
                    if (r.embeddings() == null || r.embeddings().isEmpty()) {
                        throw new IllegalStateException("Ollama returned no embedding");
                    }
                    List<Float> v = r.embeddings().get(0);
                    float[] out = new float[v.size()];
                    for (int i = 0; i < out.length; i++) {
                        out[i] = v.get(i);
                    }
                    return out;
                });
    }
}
