package dev.llmgate.access;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.YearMonth;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.stereotype.Component;

import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * What each key has used, on its way to Postgres. Requests of a busy key all add to the same row, so they are
 * summed in memory and written twice a second: one update per key instead of one per request.
 * If Postgres is down, the sums are kept and tried again. A hard crash loses at most the last half second.
 */
@Component
public class UsageLedger implements InitializingBean, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(UsageLedger.class);
    private static final Duration INTERVAL = Duration.ofMillis(500);

    private record Account(String keyId, YearMonth month) {
    }

    private record Sum(long requests, long tokens, BigDecimal usd) {
        static final Sum ZERO = new Sum(0, 0, BigDecimal.ZERO);

        Sum plus(Sum o) {
            return new Sum(requests + o.requests, tokens + o.tokens, usd.add(o.usd));
        }
    }

    private final ApiKeyStore store;
    private final Map<Account, Sum> waiting = new ConcurrentHashMap<>();
    private final Map<Account, Sum> writing = new ConcurrentHashMap<>();
    private Disposable loop;

    public UsageLedger(ApiKeyStore store) {
        this.store = store;
    }

    public void add(String keyId, YearMonth month, long tokens, BigDecimal usd) {
        waiting.merge(new Account(keyId, month), new Sum(1, tokens, usd), Sum::plus);
    }

    /**
     * This month's spending, including what isn't in Postgres yet. A sum being written right now may be counted
     * twice for a moment; for a budget that is the safe side.
     */
    public Mono<BigDecimal> spent(String keyId, YearMonth month) {
        return Mono.defer(() -> {
            Account a = new Account(keyId, month);
            BigDecimal unsaved = waiting.getOrDefault(a, Sum.ZERO).usd.add(writing.getOrDefault(a, Sum.ZERO).usd);
            return store.spent(keyId, month).map(unsaved::add);
        });
    }

    Mono<Void> flush() {
        return Flux.defer(() -> Flux.fromIterable(waiting.keySet())).concatMap(a -> {
            Sum s = waiting.computeIfPresent(a, (k, sum) -> {
                writing.put(k, sum); // inside the lock on this entry, so no reader finds it in neither map
                return null;
            }) == null ? writing.get(a) : null;
            if (s == null) {
                return Mono.<Long>empty();
            }
            return store.addUsage(a.keyId, a.month, s.requests, s.tokens, s.usd)
                    .onErrorResume(e -> {
                        waiting.merge(a, s, Sum::plus);
                        log.warn("Could not save usage of key {}, will retry: {}", a.keyId, e.toString());
                        return Mono.empty();
                    })
                    .doFinally(x -> writing.remove(a));
        }).then();
    }

    @Override
    public void afterPropertiesSet() {
        loop = Flux.interval(INTERVAL).onBackpressureDrop()
                .concatMap(t -> flush().onErrorResume(e -> Mono.empty()), 1).subscribe();
    }

    @Override
    public void destroy() {
        loop.dispose();
        try {
            flush().block(Duration.ofSeconds(5));
        } catch (RuntimeException e) {
            log.error("Could not save the last usage on shutdown: {}", e.toString());
        }
    }
}
