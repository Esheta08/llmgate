package dev.llmgate.resilience;

import java.util.Comparator;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import dev.llmgate.config.GatewayProperties;
import dev.llmgate.provider.ProviderException;
import dev.llmgate.routing.ModelRoute;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * One circuit breaker per deployment (provider + upstream model), created on first use.
 * <pre>
 * CLOSED ──(≥50% of the last 20 calls failed, or ≥80% were slow)──▶ OPEN
 * OPEN ──(30 s pass)──▶ HALF_OPEN ──(2 trial calls succeed)──▶ CLOSED
 *                               └──(trial calls fail)──▶ OPEN
 * </pre>
 * While OPEN, calls are refused instantly, so requests go straight to the fallback instead of
 * waiting for a timeout from a provider that is known to be down.
 */
@Component
public class CircuitBreakers {

    private static final Logger log = LoggerFactory.getLogger(CircuitBreakers.class);

    /** What /admin/circuits shows for one breaker. */
    public record Status(String name, String state, float failureRatePercent, float slowCallRatePercent,
            int bufferedCalls, int failedCalls, long notPermittedCalls) {
    }

    private final CircuitBreakerRegistry registry;

    public CircuitBreakers(GatewayProperties props, MeterRegistry meters) {
        GatewayProperties.Resilience.CircuitBreaker c = props.resilience().circuitBreaker();
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(c.slidingWindowSize())
                .minimumNumberOfCalls(c.minimumCalls())
                .failureRateThreshold(c.failureRateThreshold())
                .slowCallDurationThreshold(c.slowCallDuration())
                .slowCallRateThreshold(c.slowCallRateThreshold())
                .waitDurationInOpenState(c.openDuration())
                .permittedNumberOfCallsInHalfOpenState(c.halfOpenCalls())
                .automaticTransitionFromOpenToHalfOpenEnabled(false) // move to HALF_OPEN on the next call
                // A 400 is the client's fault, not the provider's: neither success nor failure.
                // Neither a bad request nor an empty answer means the provider is unhealthy.
                .ignoreException(e -> e instanceof EmptyAnswerException
                        || e instanceof ProviderException p && p.isClientError())
                .build();
        this.registry = CircuitBreakerRegistry.of(config);
        // resilience4j_circuitbreaker_state{name, state}, _calls_seconds{kind}, _failure_rate ... in Prometheus
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meters);
        registry.getEventPublisher().onEntryAdded(added -> added.getAddedEntry().getEventPublisher()
                .onStateTransition(e -> log.warn("circuit {} {}", e.getCircuitBreakerName(), e.getStateTransition())));
    }

    public CircuitBreaker forRoute(ModelRoute route) {
        return registry.circuitBreaker(deployment(route));
    }

    public static String deployment(ModelRoute route) {
        return route.provider().name() + ":" + route.upstreamModel();
    }

    public List<Status> statuses() {
        return registry.getAllCircuitBreakers().stream()
                .sorted(Comparator.comparing(CircuitBreaker::getName))
                .map(cb -> {
                    CircuitBreaker.Metrics m = cb.getMetrics();
                    return new Status(cb.getName(), cb.getState().name(), m.getFailureRate(), m.getSlowCallRate(),
                            m.getNumberOfBufferedCalls(), m.getNumberOfFailedCalls(), m.getNumberOfNotPermittedCalls());
                })
                .toList();
    }

    /** Back to CLOSED with empty history: for tests and after chaos experiments. */
    public void resetAll() {
        registry.getAllCircuitBreakers().forEach(CircuitBreaker::reset);
    }
}
