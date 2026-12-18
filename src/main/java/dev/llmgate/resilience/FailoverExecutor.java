package dev.llmgate.resilience;

import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import dev.llmgate.config.GatewayProperties;
import dev.llmgate.provider.ProviderException;
import dev.llmgate.routing.ModelRoute;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

/**
 * Runs one request against a chain of models (primary, then fallbacks) and returns the first success.
 * <pre>
 * for each model in the chain:
 *     circuit open?           → skip it instantly (no waiting on a provider known to be down)
 *     call it
 *       transient failure     → retry the same model once, after a jittered backoff (5xx, timeout, lost connection)
 *       429 / open circuit /
 *       still failing         → next model in the chain
 *       empty answer          → next model ("auto" only, see EmptyAnswerException)
 *       400                   → stop: the request itself is wrong, every model would refuse it
 * all failed                  → the last error, with a summary of every attempt
 * </pre>
 * Every call's outcome feeds that deployment's circuit breaker.
 */
@Component
public class FailoverExecutor {

    private static final Logger log = LoggerFactory.getLogger(FailoverExecutor.class);

    /** The value from the model that served the request, which model that was, and everything tried. */
    public record Served<T>(T value, ModelRoute route, List<Attempt> attempts) {
    }

    private final CircuitBreakers breakers;
    private final GatewayProperties.Resilience.Retry retry;
    private final MeterRegistry meters;

    public FailoverExecutor(CircuitBreakers breakers, GatewayProperties props, MeterRegistry meters) {
        this.breakers = breakers;
        this.retry = props.resilience().retry();
        this.meters = meters;
    }

    /**
     * @param chain    models to try, in order (from {@code ModelRegistry.resolveChain})
     * @param call     makes one call to one model; must not emit until the answer is usable
     *                 (for streams: until the first token, see {@link FirstToken})
     * @param onServed applied to the winning value, with its breaker (streams use it to report later failures)
     * @param attempts filled in as calls happen, so the caller can log them even when everything fails
     */
    public <T> Mono<Served<T>> execute(List<ModelRoute> chain, Function<ModelRoute, Mono<T>> call,
            BiFunction<T, CircuitBreaker, T> onServed, List<Attempt> attempts) {
        return tryFrom(0, chain, call, onServed, attempts);
    }

    private <T> Mono<Served<T>> tryFrom(int index, List<ModelRoute> chain, Function<ModelRoute, Mono<T>> call,
            BiFunction<T, CircuitBreaker, T> onServed, List<Attempt> attempts) {
        ModelRoute route = chain.get(index);
        return withRetry(route, call, onServed, attempts)
                .map(value -> new Served<>(value, route, List.copyOf(attempts)))
                .onErrorResume(e -> {
                    if (!(e instanceof ProviderException pe) || !pe.isFailoverable()) {
                        return Mono.error(e); // a bad request (or a bug): trying elsewhere won't help
                    }
                    if (index + 1 >= chain.size()) {
                        return Mono.error(index == 0 ? e : allFailed(pe, attempts));
                    }
                    ModelRoute next = chain.get(index + 1);
                    if (pe instanceof EmptyAnswerException) {
                        log.info("escalating {} -> {}: empty answer", route.modelId(), next.modelId());
                        Counter.builder("llmgate.escalations").description("Requests to \"auto\" moved to a stronger model")
                                .tag("from", route.modelId()).tag("to", next.modelId()).register(meters).increment();
                        return tryFrom(index + 1, chain, call, onServed, attempts);
                    }
                    log.warn("fallback {} -> {} after: {}", route.modelId(), next.modelId(), pe.getMessage());
                    Counter.builder("llmgate.fallbacks").description("Requests handed to the next model in the chain")
                            .tag("from", route.modelId()).tag("to", next.modelId())
                            .tag("reason", pe.openAiCode()).register(meters).increment();
                    return tryFrom(index + 1, chain, call, onServed, attempts);
                });
    }

    /** One model, with retries for transient failures only. */
    private <T> Mono<T> withRetry(ModelRoute route, Function<ModelRoute, Mono<T>> call,
            BiFunction<T, CircuitBreaker, T> onServed, List<Attempt> attempts) {
        return Mono.defer(() -> once(route, call, onServed, attempts))
                .retryWhen(Retry.backoff(retry.maxRetries(), retry.initialBackoff())
                        .maxBackoff(retry.maxBackoff())
                        .jitter(0.5) // spread retries out so many clients don't hit a recovering provider at once
                        .filter(e -> e instanceof ProviderException p && p.isTransient())
                        .doBeforeRetry(s -> {
                            // Logged here because the retry may end differently, e.g. at a circuit that has just opened.
                            log.warn("retrying {} after: {}", route.modelId(), s.failure().getMessage());
                            Counter.builder("llmgate.retries")
                                    .description("Retries of a transient failure on the same model")
                                    .tag("model", route.modelId()).tag("provider", route.provider().name())
                                    .register(meters).increment();
                        })
                        .onRetryExhaustedThrow((spec, signal) -> signal.failure()));
    }

    private <T> Mono<T> once(ModelRoute route, Function<ModelRoute, Mono<T>> call,
            BiFunction<T, CircuitBreaker, T> onServed, List<Attempt> attempts) {
        CircuitBreaker breaker = breakers.forRoute(route);
        if (!breaker.tryAcquirePermission()) {
            attempts.add(new Attempt(route, Attempt.Result.CIRCUIT_OPEN, "circuit_open", 0));
            count(route, Attempt.Result.CIRCUIT_OPEN);
            return Mono.error(ProviderException.circuitOpen(route.provider().name(), CircuitBreakers.deployment(route)));
        }
        long start = System.nanoTime();
        return Mono.defer(() -> call.apply(route))
                .doOnSuccess(v -> {
                    long nanos = System.nanoTime() - start;
                    breaker.onSuccess(nanos, java.util.concurrent.TimeUnit.NANOSECONDS);
                    attempts.add(new Attempt(route, Attempt.Result.SUCCESS, null, nanos / 1_000_000));
                    count(route, Attempt.Result.SUCCESS);
                })
                .doOnError(e -> {
                    long nanos = System.nanoTime() - start;
                    breaker.onError(nanos, java.util.concurrent.TimeUnit.NANOSECONDS, e);
                    String code = e instanceof ProviderException p ? p.openAiCode() : "internal_error";
                    attempts.add(new Attempt(route, Attempt.Result.ERROR, code, nanos / 1_000_000));
                    count(route, Attempt.Result.ERROR);
                })
                // Client gave up mid-call: neither success nor failure, just give the permit back.
                .doOnCancel(breaker::releasePermission)
                .map(v -> onServed.apply(v, breaker));
    }

    private void count(ModelRoute route, Attempt.Result result) {
        Counter.builder("llmgate.attempts").description("Calls to models, including retries and fallbacks")
                .tag("model", route.pricing() != null ? route.modelId() : "passthrough")
                .tag("provider", route.provider().name())
                .tag("result", result.label())
                .register(meters).increment();
    }

    /** Keeps the last failure's status, but the message lists every attempt so the client can see what happened. */
    private static ProviderException allFailed(ProviderException last, List<Attempt> attempts) {
        String tried = attempts.stream().map(Attempt::describe).collect(Collectors.joining(", "));
        return new ProviderException(last.provider(), last.status(), last.upstreamStatus(),
                "All models in the fallback chain failed [" + tried + "]. Last error: " + last.getMessage(), last);
    }
}
