package dev.llmgate.api;

import java.time.Instant;
import java.util.Locale;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ModelList;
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
            @RequestHeader(name = "X-LLMGate-Fallback", required = false) String fallbackHeader) {
        // Fallback is on by default; "X-LLMGate-Fallback: off" pins the request to the model asked for.
        boolean fallback = !"off".equalsIgnoreCase(fallbackHeader);
        if (request.isStream()) {
            return chat.stream(request, fallback).map(r -> ResponseEntity.ok()
                    .contentType(MediaType.TEXT_EVENT_STREAM)
                    .header("Cache-Control", "no-cache")
                    .header("X-Accel-Buffering", "no") // stop nginx-style proxies from buffering the stream
                    .header("X-LLMGate-Request-Id", r.requestId())
                    .header("X-LLMGate-Provider", r.route().provider().name())
                    .header("X-LLMGate-Model", r.route().modelId())
                    .header("X-LLMGate-Attempts", Integer.toString(r.attempts()))
                    .headers(h -> {
                        if (r.fallbackFrom() != null) {
                            h.set("X-LLMGate-Fallback-From", r.fallbackFrom());
                        }
                    })
                    .body(r.events()));
        }
        return chat.complete(request, fallback).map(r -> {
            ResponseEntity.BodyBuilder ok = ResponseEntity.ok()
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("X-LLMGate-Request-Id", r.requestId())
                    .header("X-LLMGate-Provider", r.route().provider().name())
                    .header("X-LLMGate-Model", r.route().modelId())
                    .header("X-LLMGate-Latency-Ms", Long.toString(r.latencyMs()))
                    .header("X-LLMGate-Attempts", Integer.toString(r.attempts()));
            if (r.fallbackFrom() != null) {
                ok.header("X-LLMGate-Fallback-From", r.fallbackFrom());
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
        return ModelList.of(registry.availableModels().stream()
                .map(m -> new ModelList.Model(m.id(), "model", now, m.provider()))
                .toList());
    }
}
