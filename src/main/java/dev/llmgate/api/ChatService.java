package dev.llmgate.api;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Service;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatCompletionResponse;
import dev.llmgate.api.dto.ErrorResponse;
import dev.llmgate.api.dto.Usage;
import dev.llmgate.cost.CostCalculator;
import dev.llmgate.observability.RequestObserver;
import dev.llmgate.observability.RequestRecord;
import dev.llmgate.observability.RequestTrace;
import dev.llmgate.provider.ChunkFactory;
import dev.llmgate.provider.ProviderException;
import dev.llmgate.resilience.FailoverExecutor;
import dev.llmgate.resilience.FirstToken;
import dev.llmgate.routing.ModelRegistry;
import dev.llmgate.routing.ModelRoute;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import tools.jackson.databind.json.JsonMapper;

/**
 * The request pipeline. Today: resolve the model chain → call it with retries, circuit breakers and
 * fallbacks → price it → record it. Later phases add steps here: rate limit, PII redaction, caches, router.
 * <p>
 * Every request is recorded exactly once through {@link RequestObserver} (metrics + request_log),
 * however it ends: success, HTTP error, error mid-stream, or the client hanging up.
 */
@Service
public class ChatService {

    /** The response plus what the gateway learned about it; the controller turns the extras into headers. */
    public record Result(ChatCompletionResponse response, ModelRoute route, Double costUsd, long latencyMs,
            String requestId, int attempts, String fallbackFrom) {
    }

    /** A stream that a model has started answering; {@code events} is ready to send as text/event-stream. */
    public record StreamResult(ModelRoute route, Flux<ServerSentEvent<String>> events, String requestId,
            int attempts, String fallbackFrom) {
    }

    private final ModelRegistry registry;
    private final CostCalculator costs;
    private final JsonMapper json;
    private final RequestObserver observer;
    private final FailoverExecutor executor;

    public ChatService(ModelRegistry registry, CostCalculator costs, JsonMapper json, RequestObserver observer,
            FailoverExecutor executor) {
        this.registry = registry;
        this.costs = costs;
        this.json = json;
        this.observer = observer;
        this.executor = executor;
    }

    /** @param fallback false when the client sent {@code X-LLMGate-Fallback: off} */
    public Mono<Result> complete(ChatCompletionRequest request, boolean fallback) {
        return Mono.defer(() -> {
            RequestTrace trace = new RequestTrace(request);
            // inner defer: errors thrown while resolving or translating become error signals, not thrown exceptions.
            return Mono.defer(() -> {
                List<ModelRoute> chain = registry.resolveChain(request.model(), fallback);
                trace.primary(chain.get(0));
                return executor.execute(chain,
                        route -> route.provider().complete(request, route.upstreamModel()),
                        (response, breaker) -> response,
                        trace.attempts())
                        .map(served -> {
                            ModelRoute route = served.route();
                            ChatCompletionResponse r = served.value();
                            trace.route(route);
                            Double cost = costs.costUsd(route.pricing(), r.usage());
                            trace.usage(r.usage(), cost);
                            if (r.choices() != null && !r.choices().isEmpty()) {
                                trace.finishReason(r.choices().get(0).finishReason());
                            }
                            return new Result(r, route, cost, trace.elapsedMs(), trace.id().toString(),
                                    served.attempts().size(), trace.fallbackFrom());
                        });
            })
                    .doOnSuccess(r -> record(trace, trace.success()))
                    .doOnError(e -> record(trace, trace.failure(e)))
                    .doOnCancel(() -> record(trace, trace.clientDisconnect()));
        });
    }

    /**
     * Streams an answer as Server-Sent Events, in OpenAI's format:
     * {@code data: <chunk>} events, then (if asked) a usage chunk, then {@code data: [DONE]}.
     * <p>
     * The returned Mono fails, like {@link #complete}, if the provider refuses the request, so the client
     * still gets a proper HTTP error. Failures after the first byte become an in-stream error event,
     * because the 200 status has already been sent.
     */
    public Mono<StreamResult> stream(ChatCompletionRequest request, boolean fallback) {
        return Mono.defer(() -> {
            RequestTrace trace = new RequestTrace(request);
            return Mono.defer(() -> {
                List<ModelRoute> chain = registry.resolveChain(request.model(), fallback);
                trace.primary(chain.get(0));
                return executor.execute(chain,
                        // Each attempt only counts as served once its first token arrives, so a provider
                        // that fails before writing anything can still be replaced without the client noticing.
                        route -> route.provider().stream(request, route.upstreamModel()).flatMap(FirstToken::await),
                        // After that, failures can't fail over, but the breaker should still hear about them.
                        (chunks, breaker) -> chunks.doOnError(e -> breaker.onError(0, TimeUnit.NANOSECONDS, e)),
                        trace.attempts())
                        .map(served -> {
                            trace.route(served.route());
                            return new StreamResult(served.route(),
                                    toEvents(served.value(), request, served.route(), trace),
                                    trace.id().toString(), served.attempts().size(), trace.fallbackFrom());
                        });
            })
                    // Only failures *before* the stream starts are recorded here; afterwards toEvents records.
                    .doOnError(e -> record(trace, trace.failure(e)))
                    .doOnCancel(() -> record(trace, trace.clientDisconnect()));
        });
    }

    private Flux<ServerSentEvent<String>> toEvents(Flux<ChatCompletionChunk> chunks, ChatCompletionRequest request,
            ModelRoute route, RequestTrace trace) {
        AtomicReference<Usage> usage = new AtomicReference<>();
        AtomicReference<ChatCompletionChunk> last = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Flux<ServerSentEvent<String>> body = chunks
                .doOnNext(c -> {
                    if (c.usage() != null) {
                        usage.set(c.usage());
                    }
                })
                // Drop chunks a client can't see: usage-only chunks (re-sent at the end, if asked)
                // and Groq's hidden-reasoning chunks.
                .filter(ChatCompletionChunk::hasVisibleChange)
                .map(ChatCompletionChunk::withoutUsage)
                .doOnNext(c -> {
                    last.set(c);
                    for (ChatCompletionChunk.Choice choice : c.choices()) {
                        trace.finishReason(choice.finishReason());
                    }
                    if (hasText(c)) {
                        trace.firstToken(); // time to first token: what users feel as speed
                    }
                })
                .map(c -> data(json.writeValueAsString(c)));

        Flux<ServerSentEvent<String>> tail = Flux.defer(() -> {
            Usage u = usage.get();
            Double cost = costs.costUsd(route.pricing(), u);
            trace.usage(u, cost);

            Flux<ServerSentEvent<String>> events = Flux.empty();
            if (request.wantsUsageInStream() && u != null) {
                ChatCompletionChunk ref = last.get();
                ChatCompletionChunk usageChunk = ref == null ? new ChunkFactory(route.upstreamModel()).usage(u)
                        : new ChatCompletionChunk(ref.id(), ref.object(), ref.created(), ref.model(), List.of(), u);
                events = Flux.just(data(json.writeValueAsString(usageChunk)));
            }
            // SSE comment lines (": ...") are ignored by OpenAI clients, so after-the-fact stats go here.
            String stats = String.format(Locale.ROOT, "llmgate id=%s provider=%s model=%s ttft_ms=%d latency_ms=%d%s",
                    trace.id(), route.provider().name(), route.modelId(),
                    trace.ttftMs() == null ? -1 : trace.ttftMs(), trace.elapsedMs(),
                    cost == null ? "" : String.format(Locale.ROOT, " cost_usd=%.8f", cost));
            return events.concatWith(Flux.just(ServerSentEvent.<String>builder().comment(stats).build(), data("[DONE]")));
        });

        return body.concatWith(tail)
                .onErrorResume(e -> {
                    // The 200 and some tokens may already be out; all we can do is tell the client in-stream.
                    // OpenAI SDKs raise an APIError when an event has an "error" key.
                    failure.set(e);
                    trace.usage(usage.get(), costs.costUsd(route.pricing(), usage.get()));
                    String message = e instanceof ProviderException p ? p.getMessage() : "Stream failed: " + e;
                    return Flux.just(data(json.writeValueAsString(ErrorResponse.of(message, "api_error", "stream_error"))));
                })
                .doFinally(signal -> {
                    if (signal == SignalType.CANCEL) {
                        // The client hung up. Cancelling also closed the provider connection, so billing stops.
                        record(trace, trace.clientDisconnect());
                    } else if (failure.get() != null) {
                        record(trace, trace.streamFailure(failure.get()));
                    } else {
                        record(trace, trace.success());
                    }
                });
    }

    private void record(RequestTrace trace, RequestRecord record) {
        if (trace.markFinished()) {
            observer.record(record);
        }
    }

    private static boolean hasText(ChatCompletionChunk c) {
        return c.choices().stream().anyMatch(ch -> ch.delta() != null && ch.delta().content() != null
                && !ch.delta().content().isEmpty());
    }

    private static ServerSentEvent<String> data(String data) {
        return ServerSentEvent.<String>builder().data(data).build();
    }
}
