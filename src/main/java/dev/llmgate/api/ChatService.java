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
import dev.llmgate.access.ApiKey;
import dev.llmgate.access.Limits;
import dev.llmgate.access.UsageLimiter;
import dev.llmgate.cache.CacheMode;
import dev.llmgate.cache.CachedAnswer;
import dev.llmgate.cache.ResponseCache;
import dev.llmgate.cost.CostCalculator;
import dev.llmgate.observability.RequestObserver;
import dev.llmgate.observability.RequestRecord;
import dev.llmgate.observability.RequestTrace;
import dev.llmgate.provider.ChunkFactory;
import dev.llmgate.provider.ProviderException;
import dev.llmgate.resilience.EmptyAnswerException;
import dev.llmgate.resilience.FailoverExecutor;
import dev.llmgate.resilience.FirstToken;
import dev.llmgate.routing.ModelRegistry;
import dev.llmgate.routing.ModelRoute;
import dev.llmgate.routing.RoutePlan;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import tools.jackson.databind.json.JsonMapper;

/**
 * The request pipeline. Today: rate limit → plan the route (one model, or the "auto" ladder) → cache lookup (exact, then semantic) → on a miss,
 * reserve tokens and budget, call the chain with retries, circuit breakers and fallbacks → price it → store it in the cache → record it and settle the reservation.
 * Later phases add steps here: PII redaction.
 * <p>
 * Every request is recorded exactly once through {@link RequestObserver} (metrics + request_log),
 * however it ends: success, HTTP error, error mid-stream, or the client hanging up.
 */
@Service
public class ChatService {

    /**
     * The response plus what the gateway learned about it; the controller turns the extras into headers.
     * {@code provider} is "cache" when no model was called.
     */
    public record Result(ChatCompletionResponse response, String provider, String modelId, Double costUsd,
            long latencyMs, String requestId, int attempts, String fallbackFrom, String cache,
            Double cacheSimilarity, Double costSavedUsd, String escalatedFrom, Limits limits) {
    }

    /** A stream that a model (or the cache) has started answering; {@code events} is ready to send. */
    public record StreamResult(String provider, String modelId, Flux<ServerSentEvent<String>> events,
            String requestId, int attempts, String fallbackFrom, String cache, Double cacheSimilarity,
            String escalatedFrom, Limits limits) {
    }

    private final ModelRegistry registry;
    private final CostCalculator costs;
    private final JsonMapper json;
    private final RequestObserver observer;
    private final FailoverExecutor executor;
    private final ResponseCache cache;
    private final UsageLimiter limiter;

    public ChatService(ModelRegistry registry, CostCalculator costs, JsonMapper json, RequestObserver observer,
            FailoverExecutor executor, ResponseCache cache, UsageLimiter limiter) {
        this.registry = registry;
        this.costs = costs;
        this.json = json;
        this.observer = observer;
        this.executor = executor;
        this.cache = cache;
        this.limiter = limiter;
    }

    /**
     * @param fallback false when the client sent {@code X-LLMGate-Fallback: off}
     * @param cacheMode from the {@code X-LLMGate-Cache} header
     */
    public Mono<Result> complete(ChatCompletionRequest request, boolean fallback, CacheMode cacheMode, ApiKey key) {
        return Mono.defer(() -> {
            RequestTrace trace = new RequestTrace(request, key);
            // inner defer: errors thrown while resolving or translating become error signals, not thrown exceptions.
            return limiter.admit(key).flatMap(admitted -> {
                trace.limits(admitted);
                RoutePlan plan = registry.plan(request.model(), fallback);
                trace.plan(plan);
                return cache.lookup(request, plan, cacheMode).flatMap(lookup -> {
                    trace.cache(lookup.status(), lookup.similarity());
                    if (lookup.isHit()) {
                        CachedAnswer a = lookup.answer();
                        trace.cacheHit(a);
                        ChatCompletionResponse r = ChatCompletionResponse.of(a.upstreamModel(), a.content(),
                                a.finishReason(), a.usage());
                        return Mono.just(new Result(r, "cache", a.modelId(), 0.0, trace.elapsedMs(),
                                trace.id().toString(), 0, null, lookup.status(), lookup.similarity(), a.costUsd(),
                                null, trace.limits()));
                    }
                    // Only now: cache hits cost nothing, so they use no tokens and no budget.
                    return reserve(trace, key, plan, request).then(Mono.defer(() -> executor.execute(plan.chain(),
                            route -> noteEscalation(trace, route, route.provider().complete(request, route.upstreamModel())
                                    .flatMap(r -> plan.canEscalateFrom(route) && r.isCutOffWithoutText()
                                            ? Mono.error(new EmptyAnswerException(route.provider().name(), r.usage()))
                                            : Mono.just(r))),
                            (response, breaker) -> response,
                            trace.attempts())))
                            .map(served -> {
                                ModelRoute route = served.route();
                                ChatCompletionResponse r = served.value();
                                trace.route(route);
                                Double cost = trace.usage(r.usage(), costs.costUsd(route.pricing(), r.usage()));
                                if (r.choices() != null && !r.choices().isEmpty()) {
                                    ChatCompletionResponse.Choice c = r.choices().get(0);
                                    trace.finishReason(c.finishReason());
                                    cache.store(lookup, route, c.message() == null ? null : c.message().content(),
                                            c.finishReason(), r.usage(), cost);
                                }
                                return new Result(r, route.provider().name(), route.modelId(), cost,
                                        trace.elapsedMs(), trace.id().toString(), served.attempts().size(),
                                        trace.fallbackFrom(), lookup.status(), lookup.similarity(), null,
                                        trace.escalatedFrom(), trace.limits());
                            });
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
    public Mono<StreamResult> stream(ChatCompletionRequest request, boolean fallback, CacheMode cacheMode, ApiKey key) {
        return Mono.defer(() -> {
            RequestTrace trace = new RequestTrace(request, key);
            return limiter.admit(key).flatMap(admitted -> {
                trace.limits(admitted);
                RoutePlan plan = registry.plan(request.model(), fallback);
                trace.plan(plan);
                return cache.lookup(request, plan, cacheMode).flatMap(lookup -> {
                    trace.cache(lookup.status(), lookup.similarity());
                    if (lookup.isHit()) {
                        CachedAnswer a = lookup.answer();
                        trace.cacheHit(a);
                        return Mono.just(new StreamResult("cache", a.modelId(), cachedEvents(a, request, trace),
                                trace.id().toString(), 0, null, lookup.status(), lookup.similarity(), null,
                                trace.limits()));
                    }
                    // Only now: cache hits cost nothing, so they use no tokens and no budget.
                    return reserve(trace, key, plan, request).then(Mono.defer(() -> executor.execute(plan.chain(),
                            // Each attempt only counts as served once its first token arrives, so a provider
                            // that fails before writing anything can still be replaced without the client noticing.
                            // The same gate catches empty answers, so "auto" can escalate a stream unnoticed too.
                            route -> noteEscalation(trace, route, route.provider().stream(request, route.upstreamModel())
                                    .flatMap(chunks -> FirstToken.await(chunks,
                                            plan.canEscalateFrom(route) ? route.provider().name() : null))),
                            // After that, failures can't fail over, but the breaker should still hear about them.
                            (chunks, breaker) -> chunks.doOnError(e -> breaker.onError(0, TimeUnit.NANOSECONDS, e)),
                            trace.attempts())))
                            .map(served -> {
                                trace.route(served.route());
                                return new StreamResult(served.route().provider().name(), served.route().modelId(),
                                        toEvents(served.value(), request, served.route(), trace, lookup),
                                        trace.id().toString(), served.attempts().size(), trace.fallbackFrom(),
                                        lookup.status(), lookup.similarity(), trace.escalatedFrom(),
                                        trace.limits());
                            });
                });
            })
                    // Only failures *before* the stream starts are recorded here; afterwards toEvents records.
                    .doOnError(e -> record(trace, trace.failure(e)))
                    .doOnCancel(() -> record(trace, trace.clientDisconnect()));
        });
    }

    /** A cached answer sent as a stream: role, the whole text in one chunk, finish, usage if asked, [DONE]. */
    private Flux<ServerSentEvent<String>> cachedEvents(CachedAnswer a, ChatCompletionRequest request, RequestTrace trace) {
        return Flux.defer(() -> {
            ChunkFactory f = new ChunkFactory(a.upstreamModel());
            List<ChatCompletionChunk> chunks = new java.util.ArrayList<>(List.of(f.role(), f.content(a.content()),
                    f.finish(a.finishReason())));
            if (request.wantsUsageInStream() && a.usage() != null) {
                chunks.add(f.usage(a.usage()));
            }
            trace.firstToken();
            return Flux.fromIterable(chunks).map(c -> data(json.writeValueAsString(c)))
                    .concatWith(Flux.defer(() -> Flux.just(ServerSentEvent.<String>builder().comment(stats(trace,
                            "cache", a.modelId(), 0.0)).build(), data("[DONE]"))));
        }).doFinally(signal -> record(trace, signal == SignalType.CANCEL ? trace.clientDisconnect() : trace.success()));
    }

    private Flux<ServerSentEvent<String>> toEvents(Flux<ChatCompletionChunk> chunks, ChatCompletionRequest request,
            ModelRoute route, RequestTrace trace, ResponseCache.Lookup lookup) {
        AtomicReference<Usage> usage = new AtomicReference<>();
        AtomicReference<ChatCompletionChunk> last = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<String> finish = new AtomicReference<>();
        StringBuilder text = new StringBuilder(); // the full answer, for the cache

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
                        if (choice.finishReason() != null) {
                            finish.set(choice.finishReason());
                        }
                        if (choice.delta() != null && choice.delta().content() != null) {
                            text.append(choice.delta().content());
                            trace.output(choice.delta().content().length());
                        }
                    }
                    if (hasText(c)) {
                        trace.firstToken(); // time to first token: what users feel as speed
                    }
                })
                .map(c -> data(json.writeValueAsString(c)));

        Flux<ServerSentEvent<String>> tail = Flux.defer(() -> {
            Usage u = usage.get();
            Double cost = trace.usage(u, costs.costUsd(route.pricing(), u));
            // The stream finished cleanly: worth keeping (store() checks finish reason and fallback).
            cache.store(lookup, route, text.toString(), finish.get(), u, cost);

            Flux<ServerSentEvent<String>> events = Flux.empty();
            if (request.wantsUsageInStream() && u != null) {
                ChatCompletionChunk ref = last.get();
                ChatCompletionChunk usageChunk = ref == null ? new ChunkFactory(route.upstreamModel()).usage(u)
                        : new ChatCompletionChunk(ref.id(), ref.object(), ref.created(), ref.model(), List.of(), u);
                events = Flux.just(data(json.writeValueAsString(usageChunk)));
            }
            return events.concatWith(Flux.just(ServerSentEvent.<String>builder()
                    .comment(stats(trace, route.provider().name(), route.modelId(), cost)).build(), data("[DONE]")));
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

    /** SSE comment lines (": ...") are ignored by OpenAI clients, so after-the-fact stats go here. */
    private static String stats(RequestTrace trace, String provider, String modelId, Double cost) {
        return String.format(Locale.ROOT, "llmgate id=%s provider=%s model=%s cache=%s%s ttft_ms=%d latency_ms=%d%s",
                trace.id(), provider, modelId, trace.cache(),
                trace.cacheSimilarity() == null ? "" : String.format(Locale.ROOT, " similarity=%.3f", trace.cacheSimilarity()),
                trace.ttftMs() == null ? -1 : trace.ttftMs(), trace.elapsedMs(),
                cost == null ? "" : String.format(Locale.ROOT, " cost_usd=%.8f", cost));
    }

    /** An empty answer is thrown away but still billed: keep its cost for the request's total. */
    private <T> Mono<T> noteEscalation(RequestTrace trace, ModelRoute route, Mono<T> call) {
        return call.doOnError(EmptyAnswerException.class,
                e -> trace.escalated(route, e.usage(), costs.costUsd(route.pricing(), e.usage())));
    }

    /** Takes the request's estimated tokens and cost from its key, or fails with 429. */
    private Mono<Void> reserve(RequestTrace trace, ApiKey key, RoutePlan plan, ChatCompletionRequest request) {
        return limiter.reserve(key, trace.limits(), plan, request).doOnNext(trace::reservation).then();
    }

    private void record(RequestTrace trace, RequestRecord record) {
        if (trace.markFinished()) {
            observer.record(record);
            if (trace.reservation() != null) {
                Usage used = trace.billableUsage(record.outcome());
                Double cost = costs.costUsd(trace.billableRoute().pricing(), used);
                limiter.settle(trace.reservation(),
                        trace.discardedTokens() + (used == null ? 0L : (long) used.promptTokens() + used.completionTokens()),
                        trace.discardedUsd() + (cost == null ? 0 : cost));
            }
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
