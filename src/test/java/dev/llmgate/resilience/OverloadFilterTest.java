package dev.llmgate.resilience;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;

import dev.llmgate.config.GatewayProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;

class OverloadFilterTest {

    final OverloadFilter filter = new OverloadFilter(new GatewayProperties("m", 1, Map.of(), null, null,
            new GatewayProperties.Resilience(null, null, 2), null, null, null), new SimpleMeterRegistry());

    static MockServerWebExchange get(String path) {
        return MockServerWebExchange.from(MockServerHttpRequest.get(path));
    }

    HttpStatus status(String path) {
        MockServerWebExchange e = get(path);
        filter.filter(e, x -> Mono.empty()).block();
        return (HttpStatus) e.getResponse().getStatusCode();
    }

    @Test
    void refusesTheExcessAndRecoversWhenRequestsEndOrAreCancelled() {
        Disposable one = filter.filter(get("/v1/a"), x -> Mono.never()).subscribe();
        Disposable two = filter.filter(get("/v1/a"), x -> Mono.never()).subscribe();
        assertThat(status("/v1/a")).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(status("/v1/a")).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE); // refusals don't use up places
        assertThat(status("/actuator/health")).isNull(); // not refused
        assertThat(status("/admin/circuits")).isNull();
        one.dispose(); // the client hung up
        assertThat(status("/v1/a")).isNull();
        assertThat(status("/v1/a")).isNull(); // finished ones give their place back
        two.dispose();
    }
}
