package dev.llmgate.api;

import java.time.Instant;
import java.util.Locale;
import java.util.stream.Stream;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ModelList;
import dev.llmgate.access.ApiKey;
import dev.llmgate.cache.CacheMode;
import dev.llmgate.routing.ModelRegistry;
import jakarta.validation.Valid;
import reactor.core.publisher.Mono;

/**
 * The OpenAI-compatible surface. The body stays exactly OpenAI's; gateway facts
 * (provider, cost, latency) travel in X-LLMGate-* headers so no client parser breaks.
 */
@RestController
@RequestMapping("/v1")
public class ChatController {

    private final ChatService chat;
    private final ModelRegistry registry;

    public ChatController(ChatService chat, ModelRegistry registry) {
        this.chat = chat;
        this.registry = registry;
    }

    /**
     * One endpoint, two response types, chosen by the request's "stream" flag (as OpenAI does):
     * JSON, or text/event-stream. Content-Type is set explicitly, because OpenAI SDKs send
     * "Accept: application/json" even when streaming.
     */
    @PostMapping(path = "/chat/completions", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<?>> chatCompletions(@Valid @RequestBody ChatCompletionRequest request,
            @RequestHeader(name = "X-LLMGate-Fallback", required = false) String fallbackHeader,
            @RequestHeader(name = "X-LLMGate-Cache", required = false) String cacheHeader,
            @RequestAttribute(name = ApiKey.ATTRIBUTE, required = false) ApiKey key) {
        // Fallback is on by default; "X-LLMGate-Fallback: off" pins the request to the model asked for.
        boolean fallback = !"off".equalsIgnoreCase(fallbackHeader);
        // Cache is on by default; "X-LLMGate-Cache: off | exact | refresh" changes that per request.
        CacheMode cacheMode = CacheMode.fromHeader(cacheHeader);
        if (request.isStream()) {
            return chat.stream(request, fallback, cacheMode, key).map(r -> ResponseEntity.ok()
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .header("Cache-Control", "no-cache")
                    .header("X-Accel-Buffering", "no") // stop nginx-style proxies from buffering the stream
                    .header("X-LLMGate-Request-Id", r.requestId())
                    .header("X-LLMGate-Provider", r.provider())
                    .header("X-LLMGate-Model", r.modelId())
                    .header("X-LLMGate-Attempts", Integer.toString(r.attempts()))
                    .header("X-LLMGate-Cache", r.cache())
                    .headers(h -> {
                        r.limits().writeTo(h);
                        if (r.fallbackFrom() != null) {
                            h.set("X-LLMGate-Fallback-From", r.fallbackFrom());
                        }
                        if (r.escalatedFrom() != null) {
                            h.set("X-LLMGate-Escalated-From", r.escalatedFrom());
                        }
                        if (r.cacheSimilarity() != null) {
                            h.set("X-LLMGate-Cache-Similarity", String.format(Locale.ROOT, "%.4f", r.cacheSimilarity()));
                        }
                    })
                    .body(r.events()));
        }
        return chat.complete(request, fallback, cacheMode, key).map(r -> {
            ResponseEntity.BodyBuilder ok = ResponseEntity.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("X-LLMGate-Request-Id", r.requestId())
                    .header("X-LLMGate-Provider", r.provider())
                    .header("X-LLMGate-Model", r.modelId())
                    .header("X-LLMGate-Latency-Ms", Long.toString(r.latencyMs()))
                    .header("X-LLMGate-Attempts", Integer.toString(r.attempts()))
                    .header("X-LLMGate-Cache", r.cache())
                    .headers(h -> r.limits().writeTo(h));
            if (r.cacheSimilarity() != null) {
                ok.header("X-LLMGate-Cache-Similarity", String.format(Locale.ROOT, "%.4f", r.cacheSimilarity()));
            }
            if (r.costSavedUsd() != null) {
                ok.header("X-LLMGate-Cost-Saved-USD", String.format(Locale.ROOT, "%.8f", r.costSavedUsd()));
            }
            if (r.fallbackFrom() != null) {
                ok.header("X-LLMGate-Fallback-From", r.fallbackFrom());
            }
            if (r.escalatedFrom() != null) {
                ok.header("X-LLMGate-Escalated-From", r.escalatedFrom());
            }
            if (r.costUsd() != null) {
                ok.header("X-LLMGate-Cost-USD", String.format(Locale.ROOT, "%.8f", r.costUsd()));
            }
            return ok.body(r.response());
        });
    }

    @GetMapping(path = "/models", produces = MediaType.APPLICATION_JSON_VALUE)
    public ModelList models() {
        long now = Instant.now().getEpochSecond();
        Stream<ModelList.Model> auto = registry.autoAvailable()
                ? Stream.of(new ModelList.Model(ModelRegistry.AUTO, "model", now, "llmgate")) : Stream.empty();
        return ModelList.of(Stream.concat(auto, registry.availableModels().stream()
                .map(m -> new ModelList.Model(m.id(), "model", now, m.provider())))
                .toList());
    }
}
