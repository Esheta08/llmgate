package dev.llmgate.provider.gemini;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.reactive.function.client.WebClient;

import dev.llmgate.provider.HttpClients;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatCompletionResponse;
import dev.llmgate.api.dto.ChatMessage;
import dev.llmgate.api.dto.Usage;
import dev.llmgate.config.GatewayProperties;
import dev.llmgate.provider.ChunkFactory;
import dev.llmgate.provider.ProviderAdapter;
import dev.llmgate.provider.ProviderErrors;
import dev.llmgate.provider.ProviderException;
import dev.llmgate.provider.SseJson;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Google Gemini. The formats differ in several ways, all handled here:
 * <ul>
 * <li>system messages go in a separate {@code systemInstruction}, not in the conversation</li>
 * <li>"assistant" is called "model"; each message is a list of {@code parts}</li>
 * <li>Gemini rejects two turns in a row from the same role, so they are merged</li>
 * <li>sampling settings live in {@code generationConfig}; max_tokens is {@code maxOutputTokens}</li>
 * <li>reasoning arrives as parts marked {@code thought}; it is billed but not shown</li>
 * <li>finish reasons are UPPER_CASE words (STOP, MAX_TOKENS, SAFETY...)</li>
 * </ul>
 */
public class GeminiAdapter implements ProviderAdapter {

    private static final String NAME = "gemini";

    private final GatewayProperties.Provider config;
    private final WebClient client;

    public GeminiAdapter(GatewayProperties.Provider config) {
        this.config = config;
        this.client = HttpClients.builder()
                .baseUrl(config.baseUrl())
                .defaultHeaders(h -> {
                    if (config.hasApiKey()) {
                        // Header rather than ?key=..., so the key never shows up in URLs or logs.
                        h.set("x-goog-api-key", config.apiKey());
                    }
                })
                .build();
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public boolean isConfigured() {
        return config.hasApiKey();
    }

    @Override
    public Mono<ChatCompletionResponse> complete(ChatCompletionRequest request, String upstreamModel) {
        return client.post()
                .uri("/models/{model}:generateContent", upstreamModel)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(toGemini(request))
                .retrieve()
                .bodyToMono(GeminiDtos.Response.class)
                .timeout(config.timeout())
                .map(r -> toOpenAi(r, upstreamModel))
                .onErrorMap(e -> ProviderErrors.map(NAME, config.timeout(), e));
    }

    private static final ParameterizedTypeReference<ServerSentEvent<String>> SSE =
            new ParameterizedTypeReference<>() {
            };

    /**
     * streamGenerateContent with alt=sse: each event is a small generateContent response.
     * usageMetadata in each event is a running total, so the last one seen is the final count.
     */
    @Override
    public Mono<Flux<ChatCompletionChunk>> stream(ChatCompletionRequest request, String upstreamModel) {
        return Mono.fromCallable(() -> toGemini(request))
                .flatMap(body -> client.post()
                        .uri("/models/{model}:streamGenerateContent?alt=sse", upstreamModel)
                        .contentType(MediaType.APPLICATION_JSON)
                        .accept(MediaType.TEXT_EVENT_STREAM)
                        .bodyValue(body)
                        .retrieve()
                        .toEntityFlux(SSE)
                        .timeout(config.timeout()))
                .map(entity -> {
                    ChunkFactory chunks = new ChunkFactory(upstreamModel);
                    AtomicReference<GeminiDtos.UsageMetadata> usage = new AtomicReference<>();
                    Flux<ChatCompletionChunk> events = Objects.requireNonNull(entity.getBody())
                            .timeout(config.timeout())
                            .map(ServerSentEvent::data)
                            .filter(Objects::nonNull)
                            .map(data -> SseJson.parse(NAME, data, GeminiDtos.Response.class))
                            .doOnNext(r -> {
                                if (r.usageMetadata() != null) {
                                    usage.set(r.usageMetadata());
                                }
                            })
                            .concatMapIterable(r -> toChunks(r, chunks));
                    return Flux.just(chunks.role())
                            .concatWith(events)
                            .concatWith(Flux.defer(() -> usage.get() == null ? Flux.empty()
                                    : Flux.just(chunks.usage(usage(usage.get())))))
                            .onErrorMap(e -> ProviderErrors.map(NAME, config.timeout(), e));
                })
                .onErrorMap(e -> ProviderErrors.map(NAME, config.timeout(), e));
    }

    static List<ChatCompletionChunk> toChunks(GeminiDtos.Response r, ChunkFactory chunks) {
        List<ChatCompletionChunk> out = new ArrayList<>(2);
        if (r.candidates() == null || r.candidates().isEmpty()) {
            if (r.promptFeedback() != null && r.promptFeedback().blockReason() != null) {
                out.add(chunks.finish("content_filter"));
            }
            return out;
        }
        GeminiDtos.Candidate c = r.candidates().get(0);
        String text = visibleText(c);
        if (!text.isEmpty()) {
            out.add(chunks.content(text));
        }
        if (c.finishReason() != null) {
            out.add(chunks.finish(finishReason(c.finishReason())));
        }
        return out;
    }

    static GeminiDtos.Request toGemini(ChatCompletionRequest request) {
        String system = request.messages().stream()
                .filter(m -> "system".equals(m.role()) || "developer".equals(m.role()))
                .map(ChatMessage::content)
                .collect(Collectors.joining("\n\n"));

        List<GeminiDtos.Content> contents = new ArrayList<>();
        for (ChatMessage m : request.messages()) {
            if ("system".equals(m.role()) || "developer".equals(m.role())) {
                continue;
            }
            String role = "assistant".equals(m.role()) ? "model" : "user";
            GeminiDtos.Part part = GeminiDtos.Part.text(m.content());
            GeminiDtos.Content last = contents.isEmpty() ? null : contents.get(contents.size() - 1);
            if (last != null && last.role().equals(role)) {
                List<GeminiDtos.Part> merged = new ArrayList<>(last.parts());
                merged.add(part);
                contents.set(contents.size() - 1, new GeminiDtos.Content(role, merged));
            } else {
                contents.add(new GeminiDtos.Content(role, List.of(part)));
            }
        }
        if (contents.isEmpty()) {
            throw new ProviderException(NAME, HttpStatus.BAD_REQUEST,
                    "Gemini needs at least one user or assistant message, not only system messages");
        }

        GeminiDtos.Content systemInstruction = system.isEmpty() ? null
                : new GeminiDtos.Content(null, List.of(GeminiDtos.Part.text(system)));
        GeminiDtos.GenerationConfig generation = request.temperature() == null && request.topP() == null
                && request.maxTokens() == null ? null
                        : new GeminiDtos.GenerationConfig(request.temperature(), request.topP(), request.maxTokens());
        return new GeminiDtos.Request(systemInstruction, contents, generation);
    }

    static ChatCompletionResponse toOpenAi(GeminiDtos.Response r, String requestedModel) {
        String model = r.modelVersion() == null ? requestedModel : r.modelVersion();
        Usage usage = usage(r.usageMetadata());

        if (r.candidates() == null || r.candidates().isEmpty()) {
            // Prompt was blocked before any answer was produced.
            return ChatCompletionResponse.of(model, "", "content_filter", usage);
        }
        GeminiDtos.Candidate c = r.candidates().get(0);
        return ChatCompletionResponse.of(model, visibleText(c), finishReason(c.finishReason()), usage);
    }

    /** The answer text, without the parts that are the model's hidden reasoning. */
    static String visibleText(GeminiDtos.Candidate c) {
        return c.content() == null || c.content().parts() == null ? ""
                : c.content().parts().stream()
                        .filter(p -> !Boolean.TRUE.equals(p.thought()) && p.text() != null)
                        .map(GeminiDtos.Part::text)
                        .collect(Collectors.joining());
    }

    /** Thinking tokens are billed as output, so they count toward completion_tokens (OpenAI does the same). */
    static Usage usage(GeminiDtos.UsageMetadata u) {
        if (u == null) {
            return Usage.of(0, 0);
        }
        int prompt = u.promptTokenCount() == null ? 0 : u.promptTokenCount();
        int completion = (u.candidatesTokenCount() == null ? 0 : u.candidatesTokenCount())
                + (u.thoughtsTokenCount() == null ? 0 : u.thoughtsTokenCount());
        return Usage.of(prompt, completion);
    }

    static String finishReason(String gemini) {
        if (gemini == null) {
            return "stop";
        }
        return switch (gemini) {
            case "MAX_TOKENS" -> "length";
            case "SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "IMAGE_SAFETY" -> "content_filter";
            default -> "stop";
        };
    }
}
