package dev.llmgate.provider.ollama;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.client.WebClient;

import dev.llmgate.provider.HttpClients;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatCompletionResponse;
import dev.llmgate.api.dto.Usage;
import dev.llmgate.config.GatewayProperties;
import dev.llmgate.provider.ProviderAdapter;
import dev.llmgate.provider.ChunkFactory;
import dev.llmgate.provider.ProviderErrors;
import dev.llmgate.provider.ProviderException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Talks to Ollama through its native API and converts to/from the OpenAI format. */
public class OllamaAdapter implements ProviderAdapter {

    private static final String NAME = "ollama";

    private final WebClient client;
    private final GatewayProperties.Provider config;

    public OllamaAdapter(GatewayProperties.Provider config) {
        this.config = config;
        this.client = HttpClients.builder().baseUrl(config.baseUrl()).build();
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public boolean isConfigured() {
        return true; // local, no key needed
    }

    @Override
    public Mono<ChatCompletionResponse> complete(ChatCompletionRequest request, String upstreamModel) {
        return client.post()
                .uri("/api/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(toOllama(request, upstreamModel, false))
                .retrieve()
                .bodyToMono(OllamaDtos.ChatResponse.class)
                .timeout(config.timeout())
                .map(this::toOpenAi)
                .onErrorMap(e -> ProviderErrors.map(NAME, config.timeout(), e));
    }

    /** Ollama streams newline-delimited JSON objects; the last one has done=true and the token counts. */
    @Override
    public Mono<Flux<ChatCompletionChunk>> stream(ChatCompletionRequest request, String upstreamModel) {
        return client.post()
                .uri("/api/chat")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_NDJSON)
                .bodyValue(toOllama(request, upstreamModel, true))
                .retrieve()
                .toEntityFlux(OllamaDtos.ChatResponse.class)
                .timeout(config.timeout())
                .map(entity -> {
                    ChunkFactory chunks = new ChunkFactory(upstreamModel);
                    Flux<ChatCompletionChunk> body = Objects.requireNonNull(entity.getBody())
                            .timeout(config.timeout())
                            .concatMapIterable(line -> toChunks(line, chunks))
                            .onErrorMap(e -> ProviderErrors.map(NAME, config.timeout(), e));
                    return Flux.just(chunks.role()).concatWith(body);
                })
                .onErrorMap(e -> ProviderErrors.map(NAME, config.timeout(), e));
    }

    static List<ChatCompletionChunk> toChunks(OllamaDtos.ChatResponse line, ChunkFactory chunks) {
        if (line.error() != null) {
            throw new ProviderException(NAME, HttpStatus.BAD_GATEWAY, 0, "ollama failed mid-stream: " + line.error(), null);
        }
        List<ChatCompletionChunk> out = new ArrayList<>(3);
        String text = line.message() == null ? null : line.message().content();
        if (text != null && !text.isEmpty()) {
            out.add(chunks.content(text));
        }
        if (Boolean.TRUE.equals(line.done())) {
            out.add(chunks.finish(line.doneReason() == null ? "stop" : line.doneReason()));
            out.add(chunks.usage(Usage.of(
                    line.promptEvalCount() == null ? 0 : line.promptEvalCount(),
                    line.evalCount() == null ? 0 : line.evalCount())));
        }
        return out;
    }

    OllamaDtos.ChatRequest toOllama(ChatCompletionRequest request, String model, boolean stream) {
        List<OllamaDtos.Message> messages = request.messages().stream()
                .map(m -> new OllamaDtos.Message(m.role(), m.content()))
                .toList();
        // Ollama calls max_tokens "num_predict" and nests sampling settings under "options".
        OllamaDtos.Options options = new OllamaDtos.Options(request.temperature(), request.topP(), request.maxTokens());
        return new OllamaDtos.ChatRequest(model, messages, stream, options);
    }

    ChatCompletionResponse toOpenAi(OllamaDtos.ChatResponse response) {
        int prompt = response.promptEvalCount() == null ? 0 : response.promptEvalCount();
        int completion = response.evalCount() == null ? 0 : response.evalCount();
        String content = response.message() == null ? "" : response.message().content();
        // Ollama says "length" when num_predict cut the answer short, the same word OpenAI uses.
        String finish = response.doneReason() == null ? "stop" : response.doneReason();
        return ChatCompletionResponse.of(response.model(), content, finish, Usage.of(prompt, completion));
    }
}
