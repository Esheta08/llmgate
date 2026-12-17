package dev.llmgate.provider;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;

/** One place that decides what HTTP status the gateway's client sees for each kind of provider failure. */
public final class ProviderErrors {

    private static final int MAX_BODY_IN_MESSAGE = 300;

    private ProviderErrors() {
    }

    public static Throwable map(String provider, Duration timeout, Throwable e) {
        if (e instanceof ProviderException) {
            return e;
        }
        if (e instanceof WebClientResponseException r) {
            int upstream = r.getStatusCode().value();
            String body = r.getResponseBodyAsString();
            if (body.length() > MAX_BODY_IN_MESSAGE) {
                body = body.substring(0, MAX_BODY_IN_MESSAGE) + "...";
            }
            String message = provider + " returned " + upstream + ": " + body;
            HttpStatus status = switch (upstream) {
                case 400, 422 -> HttpStatus.BAD_REQUEST;       // the client's request is wrong: tell them
                case 404 -> HttpStatus.NOT_FOUND;              // unknown model
                case 429 -> HttpStatus.TOO_MANY_REQUESTS;      // provider rate limit
                // 401/403: the *gateway's* key is wrong. That's our fault, not the client's, so 502.
                default -> HttpStatus.BAD_GATEWAY;
            };
            return new ProviderException(provider, status, upstream, message, e);
        }
        if (e instanceof TimeoutException) {
            return new ProviderException(provider, HttpStatus.GATEWAY_TIMEOUT, 0,
                    provider + " did not answer within " + timeout, e);
        }
        if (e instanceof WebClientRequestException) {
            // Message names the host but never the API key (keys travel in headers, not URLs).
            return new ProviderException(provider, HttpStatus.BAD_GATEWAY, 0,
                    "Cannot reach " + provider + ": " + e.getMessage(), e);
        }
        return new ProviderException(provider, HttpStatus.BAD_GATEWAY, 0, provider + " call failed: " + e, e);
    }
}
