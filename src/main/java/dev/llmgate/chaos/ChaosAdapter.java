package dev.llmgate.chaos;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.http.HttpStatus;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatCompletionResponse;
import dev.llmgate.provider.ProviderAdapter;
import dev.llmgate.provider.ProviderErrors;
import dev.llmgate.provider.ProviderException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Wraps a real adapter and, when a {@link Fault} is switched on for its provider, makes calls fail the
 * way real providers fail: an error status, a slow answer or hang, or a stream that breaks off.
 * The failures look exactly like real ones (same exception, same status mapping), so the retry,
 * circuit breaker and fallback code can't tell the difference. Used for outage experiments.
 */
public class ChaosAdapter implements ProviderAdapter {

    private final ProviderAdapter delegate;
    private final ChaosState chaos;
    private final Duration timeout;

    public ChaosAdapter(ProviderAdapter delegate, ChaosState chaos, Duration timeout) {
        this.delegate = delegate;
        this.chaos = chaos;
        this.timeout = timeout;
    }

    @Override
    public String name() {
        return delegate.name();
    }

    @Override
    public boolean isConfigured() {
        return delegate.isConfigured();
    }

    @Override
    public Mono<ChatCompletionResponse> complete(ChatCompletionRequest request, String upstreamModel) {
        return Mono.defer(() -> {
            Fault f = chaos.get(name());
            if (f == null) {
                return delegate.complete(request, upstreamModel);
            }
            return before(f).then(Mono.defer(() -> delegate.complete(request, upstreamModel)));
        });
    }

    @Override
    public Mono<Flux<ChatCompletionChunk>> stream(ChatCompletionRequest request, String upstreamModel) {
        return Mono.defer(() -> {
            Fault f = chaos.get(name());
            if (f == null) {
                return delegate.stream(request, upstreamModel);
            }
            return before(f).then(Mono.defer(() -> delegate.stream(request, upstreamModel)))
                    .map(chunks -> roll(f.streamErrorRateOrZero())
                            ? chunks.take(f.streamErrorAfterOrDefault()).concatWith(Mono.error(new ProviderException(name(),
                                    HttpStatus.BAD_GATEWAY, 0, name() + " failed mid-stream: chaos: injected stream break", null)))
                            : chunks);
        });
    }

    /** Delay (as a timeout would see it), then maybe fail. */
    private Mono<Void> before(Fault f) {
        Mono<Void> delay = f.latencyOrZero() > 0 ? Mono.delay(Duration.ofMillis(f.latencyOrZero())).then() : Mono.empty();
        return delay.timeout(timeout)
                .onErrorMap(e -> ProviderErrors.map(name(), timeout, e))
                .then(Mono.defer(() -> roll(f.errorRateOrZero())
                        ? Mono.error(new ProviderException(name(), statusFor(f.statusOrDefault()), f.statusOrDefault(),
                                name() + " returned " + f.statusOrDefault() + ": chaos: injected failure", null))
                        : Mono.empty()));
    }

    /** Same mapping as ProviderErrors applies to real upstream statuses. */
    private static HttpStatus statusFor(int upstream) {
        return switch (upstream) {
            case 400, 422 -> HttpStatus.BAD_REQUEST;
            case 404 -> HttpStatus.NOT_FOUND;
            case 429 -> HttpStatus.TOO_MANY_REQUESTS;
            default -> HttpStatus.BAD_GATEWAY;
        };
    }

    private static boolean roll(double rate) {
        return rate > 0 && ThreadLocalRandom.current().nextDouble() < rate;
    }
}
