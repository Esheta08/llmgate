package dev.llmgate.resilience;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;

import dev.llmgate.config.GatewayProperties;
import dev.llmgate.provider.HttpClients;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Mono;

/**
 * Load shedding: beyond a fixed number of requests in progress, new ones get an immediate 503.
 * <p>
 * A non-blocking server accepts everything, so without this an overloaded gateway queues work in memory until
 * every request takes many seconds and nobody is served well. Refusing the excess keeps the rest fast.
 * Runs first, before any other work, so a refusal costs almost nothing. Health checks and /admin always get in.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class OverloadFilter implements WebFilter {

    private static final byte[] BODY = ("{\"error\":{\"message\":\"The gateway is at capacity. Try again shortly.\","
            + "\"type\":\"api_error\",\"code\":\"overloaded\"}}").getBytes(StandardCharsets.UTF_8);

    private final AtomicInteger inProgress = new AtomicInteger();
    private final int limit;
    private final MeterRegistry meters;

    public OverloadFilter(GatewayProperties props, MeterRegistry meters) {
        this.limit = props.resilience().maxConcurrentRequests();
        this.meters = meters;
        if (limit > HttpClients.MAX_CONNECTIONS_PER_HOST) {
            throw new IllegalStateException("llmgate.resilience.max-concurrent-requests can't be above "
                    + HttpClients.MAX_CONNECTIONS_PER_HOST + ", the size of the provider connection pool");
        }
        Gauge.builder("llmgate.requests.in.progress", inProgress, AtomicInteger::get).register(meters);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getPath().pathWithinApplication().value();
        if (path.startsWith("/actuator/") || path.startsWith("/admin/")) {
            return chain.filter(exchange);
        }
        return Mono.defer(() -> {
            if (inProgress.incrementAndGet() > limit) {
                inProgress.decrementAndGet();
                return refuse(exchange.getResponse());
            }
            // Ends when the last byte is sent, so a stream counts for as long as it runs.
            return chain.filter(exchange).doFinally(s -> inProgress.decrementAndGet());
        });
    }

    private Mono<Void> refuse(ServerHttpResponse response) {
        meters.counter("llmgate.rejected", "reason", "overloaded").increment();
        response.setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        response.getHeaders().set("Retry-After", "1");
        return response.writeWith(Mono.fromSupplier(() -> response.bufferFactory().wrap(BODY)));
    }
}
