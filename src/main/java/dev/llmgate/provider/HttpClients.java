package dev.llmgate.provider;

import java.time.Duration;

import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;

import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

/**
 * The connection pool for calls to providers.
 * <p>
 * Reactor Netty's default is 500 connections per host, then a queue, then an error. That error looks like a
 * provider failure, so under heavy load the circuit breaker would cut off a healthy provider. This pool is larger
 * than the number of requests the gateway lets in (see OverloadFilter), so it can't be what runs out.
 */
public final class HttpClients {

    public static final int MAX_CONNECTIONS_PER_HOST = 4000;

    private static final ConnectionProvider POOL = ConnectionProvider.builder("providers")
            .maxConnections(MAX_CONNECTIONS_PER_HOST)
            .maxIdleTime(Duration.ofSeconds(30)) // before the far side closes it: reusing a dead connection fails a request
            .evictInBackground(Duration.ofSeconds(30))
            .build();

    private HttpClients() {
    }

    public static WebClient.Builder builder() {
        return WebClient.builder().clientConnector(new ReactorClientHttpConnector(HttpClient.create(POOL)));
    }
}
