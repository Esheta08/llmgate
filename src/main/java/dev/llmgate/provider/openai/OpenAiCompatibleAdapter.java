package dev.llmgate.provider.openai;

import java.util.Objects;

import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpHeaders;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.client.WebClient;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatCompletionResponse;
import dev.llmgate.config.GatewayProperties;
import dev.llmgate.provider.ProviderAdapter;
import dev.llmgate.provider.ProviderErrors;
import dev.llmgate.provider.ProviderException;
import dev.llmgate.provider.SseJson;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * For any provider that already speaks the OpenAI chat format (Groq, OpenAI itself, Together, vLLM...).
 * The only work is swapping in the provider's model id and adding its API key.
 */
public class OpenAiCompatibleAdapter implements ProviderAdapter {

    private final String name;
    private final GatewayProperties.Provider config;
    private final WebClient client;

    public OpenAiCompatibleAdapter(String name, GatewayProperties.Provider config) {
        this.name = name;
        this.config = config;
        this.client = WebClient.builder()
                .baseUrl(config.baseUrl())
                .defaultHeaders(h -> {
                    if (config.hasApiKey()) {
                        h.setBearerAuth(config.apiKey());
                    }
                })
                .build();
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public boolean isConfigured() {
        return config.hasApiKey();
    }

    @Override
    public Mono<ChatCompletionResponse> complete(ChatCompletionRequest request, String upstreamModel) {
        return client.post()
                .uri("/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .header(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON_VALUE)
                .bodyValue(request.forUpstream(upstreamModel, false))
                .retrieve()
                .bodyToMono(ChatCompletionResponse.class)
                .timeout(config.timeout())
                .flatMap(this::validate)
                .onErrorMap(e -> ProviderErrors.map(name, config.timeout(), e));
    }

    private static final ParameterizedTypeReference<ServerSentEvent<String>> SSE =
            new ParameterizedTypeReference<>() {
            };

    /** Already OpenAI chunks: parse each event, stop at the [DONE] marker. */
    @Override
    public Mono<Flux<ChatCompletionChunk>> stream(ChatCompletionRequest request, String upstreamModel) {
        return client.post()
                .uri("/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .bodyValue(request.forUpstream(upstreamModel, true))
                .retrieve()
                .toEntityFlux(SSE)
                .timeout(config.timeout()) // until the provider answers with a status
                .map(entity -> Objects.requireNonNull(entity.getBody())
                        .timeout(config.timeout()) // longest allowed silence between events
                        .map(ServerSentEvent::data)
                        .filter(Objects::nonNull)
                        .takeWhile(data -> !"[DONE]".equals(data.trim()))
                        .map(data -> SseJson.parse(name, data, ChatCompletionChunk.class))
                        .onErrorMap(e -> ProviderErrors.map(name, config.timeout(), e)))
                .onErrorMap(e -> ProviderErrors.map(name, config.timeout(), e));
    }

    /** A 200 with no choices or usage is still a broken answer; don't pass it on as success. */
    private Mono<ChatCompletionResponse> validate(ChatCompletionResponse r) {
        if (r.choices() == null || r.choices().isEmpty() || r.usage() == null) {
            return Mono.error(new ProviderException(name, org.springframework.http.HttpStatus.BAD_GATEWAY,
                    name + " returned a response with no choices or usage"));
        }
        return Mono.just(r);
    }
}
