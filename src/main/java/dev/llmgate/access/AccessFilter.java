package dev.llmgate.access;

import java.security.MessageDigest;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.PathContainer;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.util.pattern.PathPattern;
import org.springframework.web.util.pattern.PathPatternParser;

import dev.llmgate.api.dto.ErrorResponse;
import dev.llmgate.config.GatewayProperties;
import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

/**
 * Who is calling? Checked before anything else, including reading the body.
 * <pre>
 * /actuator/**   open (health checks, Prometheus): keep it off the public internet
 * /admin/**      the admin key, from LLMGATE_ADMIN_KEY; nobody if that isn't set
 * anything else  an API key
 * </pre>
 * Both are sent as {@code Authorization: Bearer ...}, which is what OpenAI SDKs do with their api_key.
 * Closed by default: a new endpoint needs a key unless it is listed here. Paths are matched with Spring's own
 * matcher, the one that picks the controller, so an odd spelling of a path can't reach one unchecked.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 100)
public class AccessFilter implements WebFilter {

    private static final Logger log = LoggerFactory.getLogger(AccessFilter.class);
    private static final int MIN_ADMIN_KEY = 24;
    private static final PathPattern OPEN = PathPatternParser.defaultInstance.parse("/actuator/**");
    private static final PathPattern ADMIN = PathPatternParser.defaultInstance.parse("/admin/**");

    private final boolean enabled;
    private final String adminHash;
    private final ApiKeyStore keys;
    private final JsonMapper json;
    private final MeterRegistry meters;

    public AccessFilter(GatewayProperties props, ApiKeyStore keys, JsonMapper json, MeterRegistry meters) {
        GatewayProperties.Access access = props.access();
        this.enabled = access.enabled();
        this.keys = keys;
        this.json = json;
        this.meters = meters;
        String admin = access.adminKey();
        if (admin != null && !admin.isBlank() && admin.length() < MIN_ADMIN_KEY) {
            throw new IllegalStateException("LLMGATE_ADMIN_KEY is too short: use at least " + MIN_ADMIN_KEY
                    + " random characters, e.g. from: openssl rand -hex 24");
        }
        this.adminHash = admin == null || admin.isBlank() ? null : ApiKeyStore.sha256(admin);
        if (!enabled) {
            log.warn("Access control is OFF: anyone who can reach this port can use every model and /admin");
        } else if (adminHash == null) {
            log.warn("LLMGATE_ADMIN_KEY is not set, so /admin is closed and no API keys can be created");
        }
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        PathContainer path = exchange.getRequest().getPath().pathWithinApplication();
        if (!enabled || OPEN.matches(path)) {
            return chain.filter(exchange);
        }
        String secret = bearer(exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION));
        if (ADMIN.matches(path)) {
            if (adminHash == null) {
                return refuse(exchange, HttpStatus.FORBIDDEN, "admin_disabled", "/admin is closed: LLMGATE_ADMIN_KEY is not set.");
            }
            // Compared as hashes, in constant time, so response times reveal nothing about the key.
            return secret != null && MessageDigest.isEqual(ApiKeyStore.sha256(secret).getBytes(), adminHash.getBytes())
                    ? chain.filter(exchange)
                    : refuse(exchange, HttpStatus.UNAUTHORIZED, "invalid_admin_key", "This endpoint needs the admin key.");
        }
        return keys.authenticate(secret)
                .map(java.util.Optional::of).defaultIfEmpty(java.util.Optional.empty())
                // Resolve errors here, before the chain runs, so a failure in a controller is never taken for one.
                .<Mono<Void>>map(key -> {
                    if (key.isEmpty()) {
                        return refuse(exchange, HttpStatus.UNAUTHORIZED, "invalid_api_key", secret == null
                                ? "No API key. Send it as: Authorization: Bearer llmg_..." : "Invalid or revoked API key.");
                    }
                    exchange.getAttributes().put(ApiKey.ATTRIBUTE, key.get());
                    return chain.filter(exchange);
                })
                .onErrorResume(e -> {
                    log.warn("Could not check an API key: {}", e.toString());
                    return Mono.just(refuse(exchange, HttpStatus.SERVICE_UNAVAILABLE, "auth_unavailable",
                            "The gateway can't check API keys right now."));
                })
                .flatMap(next -> next);
    }

    private static String bearer(String header) {
        return header != null && header.regionMatches(true, 0, "Bearer ", 0, 7) ? header.substring(7).trim() : null;
    }

    private Mono<Void> refuse(ServerWebExchange exchange, HttpStatus status, String code, String message) {
        meters.counter("llmgate.rejected", "reason", code).increment();
        ServerHttpResponse response = exchange.getResponse();
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        if (status == HttpStatus.UNAUTHORIZED) {
            response.getHeaders().set(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
        }
        String type = status.is5xxServerError() ? "api_error" : "invalid_request_error";
        byte[] body = json.writeValueAsBytes(ErrorResponse.of(message, type, code));
        return response.writeWith(Mono.fromSupplier(() -> response.bufferFactory().wrap(body)));
    }
}
