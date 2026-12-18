package dev.llmgate.access;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.Usage;
import dev.llmgate.config.GatewayProperties;
import dev.llmgate.cost.CostCalculator;
import dev.llmgate.routing.ModelRoute;
import dev.llmgate.routing.RoutePlan;
import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

/**
 * Enforces each key's limits, in three steps around a request:
 * <pre>
 * admit    one token from the request bucket (every request, cache hits too)
 * reserve  on a cache miss: estimated tokens from the token bucket, estimated cost held against the budget
 * settle   when the request ends, however it ends: swap the estimates for the real numbers
 * </pre>
 * Reserving first matters: if the cost were only added afterwards, a burst of parallel requests would all
 * see "budget left" and overspend together.
 * <p>
 * Buckets live in Redis, shared by all gateway instances, as atomic Lua scripts (see resources/redis).
 * Postgres holds the spending that counts; Redis has a copy, re-read every few minutes.
 * <p>
 * If Redis fails, rate limits are skipped (better an unlimited minute than an outage), but budgets, which
 * protect money, are checked in Postgres instead; if that fails too, the request is refused.
 */
@Component
public class UsageLimiter {

    private static final Logger log = LoggerFactory.getLogger(UsageLimiter.class);
    private static final BigDecimal NANO = BigDecimal.valueOf(1_000_000_000L);
    /** Longer than any request can take; after this, a hold whose gateway crashed is dropped. */
    private static final Duration HOLD_LIFETIME = Duration.ofMinutes(15);
    private static final Duration SPENT_LIFETIME = Duration.ofMinutes(10);

    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> ADMIT = script("admit"), RESERVE = script("reserve"), SETTLE = script("settle");

    private final ReactiveStringRedisTemplate redis;
    private final ApiKeyStore keys;
    private final CostCalculator costs;
    private final GatewayProperties.Access config;
    private final MeterRegistry meters;

    public UsageLimiter(ReactiveStringRedisTemplate redis, ApiKeyStore keys, CostCalculator costs, GatewayProperties props,
            MeterRegistry meters) {
        this.redis = redis;
        this.keys = keys;
        this.costs = costs;
        this.config = props.access();
        this.meters = meters;
    }

    /** @param key null when access control is off: nothing is limited */
    public Mono<Limits> admit(ApiKey key) {
        if (key == null || key.rpm() == null) {
            return Mono.just(Limits.NONE);
        }
        return run(ADMIT, List.of(redisKey("rpm", key)), key.rpm())
                .map(r -> {
                    Limits limits = new Limits(key.rpm(), r.get(1), null, null);
                    if (r.get(0) == 0) {
                        throw rejected("requests", AccessException.rateLimited("requests", key.rpm(), r.get(2), limits));
                    }
                    return limits;
                })
                .onErrorResume(e -> !(e instanceof AccessException), e -> {
                    failedOpen(e);
                    return Mono.just(Limits.NONE);
                });
    }

    /** Empty when access control is off. */
    public Mono<Reservation> reserve(ApiKey key, Limits soFar, RoutePlan plan, ChatCompletionRequest request) {
        if (key == null) {
            return Mono.empty();
        }
        int prompt = estimateTokens(request);
        // max_tokens is the client's number: never let a negative one turn the reservation into a refund.
        int answer = request.maxTokens() == null ? config.defaultAnswerTokens() : Math.max(0, request.maxTokens());
        long wanted = (long) prompt + answer;
        // A request bigger than the whole bucket could never pass: let it through on a full bucket, into debt.
        long tokens = key.tpm() == null ? wanted : Math.min(wanted, key.tpm());
        long hold = 0;
        if (key.monthlyBudgetUsd() != null) {
            for (ModelRoute r : plan.chain()) {
                if (r.pricing() == null) {
                    return Mono.error(rejected("unpriced", AccessException.unpriced(r.modelId())));
                }
            }
            hold = nano(worstCase(plan, new Usage(prompt, answer, (int) Math.min(Integer.MAX_VALUE, wanted))));
        }
        boolean held = hold > 0;
        long holdNano = hold;
        Reservation res = new Reservation(UUID.randomUUID().toString(), key, YearMonth.now(ZoneOffset.UTC), prompt, tokens,
                held, soFar);
        if (key.tpm() == null && !held) {
            return Mono.just(res);
        }
        long budget = key.monthlyBudgetUsd() == null ? -1 : nano(key.monthlyBudgetUsd());
        Mono<List<Long>> attempt = Mono.defer(() -> run(RESERVE, scriptKeys(res), key.tpm() == null ? -1 : key.tpm(), tokens,
                budget, holdNano, res.id(), HOLD_LIFETIME.toMillis()));
        return attempt
                .flatMap(r -> r.get(0) == 3 ? seedSpent(res).then(attempt) : Mono.just(r))
                .map(r -> switch (r.get(0).intValue()) {
                    case 0 -> withLimits(res, key.tpm() == null ? soFar : soFar.withTokens(key.tpm(), r.get(1)));
                    case 1 -> throw rejected("tokens", AccessException.rateLimited("tokens", key.tpm(), r.get(2),
                            soFar.withTokens(key.tpm(), r.get(1))));
                    case 2 -> throw rejected("budget", AccessException.overBudget(key));
                    default -> throw new IllegalStateException("Could not load the key's spending into Redis");
                })
                .onErrorResume(e -> !(e instanceof AccessException), e -> {
                    failedOpen(e);
                    return held ? checkBudgetInPostgres(res, budget, holdNano) : Mono.just(res);
                });
    }

    /**
     * Never fails and is not waited for: the client already has its answer.
     *
     * @param tokens  really used (or the best guess, if the client hung up before the provider said)
     * @param costUsd really spent
     */
    public void settle(Reservation res, long tokens, double costUsd) {
        ApiKey key = res.key();
        BigDecimal usd = BigDecimal.valueOf(costUsd).setScale(9, java.math.RoundingMode.HALF_UP);
        Mono<Long> saved = tokens == 0 && costUsd == 0 ? Mono.just(0L) : keys.addUsage(key.id(), res.month(), tokens, usd)
                .retryWhen(Retry.backoff(4, Duration.ofMillis(200)))
                .onErrorResume(e -> {
                    meters.counter("llmgate.usage.lost").increment();
                    log.error("Could not save usage of key {} ({} tokens, ${}): {}", key.id(), tokens, usd, e.toString());
                    return Mono.just(0L);
                });
        // Postgres first: if Redis re-reads in between, the cost is counted twice for a few minutes, never missed.
        saved.then(key.tpm() == null && key.monthlyBudgetUsd() == null ? Mono.empty()
                        : run(SETTLE, scriptKeys(res), key.tpm() == null ? -1 : key.tpm(), res.tokens() - tokens, res.id(), nano(usd)))
                .subscribe(r -> { }, this::failedOpen);
    }

    /** The whole ladder can be billed for one "auto" request; otherwise at most one model of the chain is. */
    private BigDecimal worstCase(RoutePlan plan, Usage usage) {
        double ladder = plan.ladder().stream().mapToDouble(r -> costs.costUsd(r.pricing(), usage)).sum();
        double single = plan.chain().stream().mapToDouble(r -> costs.costUsd(r.pricing(), usage)).max().orElse(0);
        return BigDecimal.valueOf(Math.max(ladder, single));
    }

    private Mono<Boolean> seedSpent(Reservation res) {
        return keys.spent(res.key().id(), res.month()).flatMap(usd -> redis.opsForValue()
                .setIfAbsent(spentKey(res), Long.toString(nano(usd)), SPENT_LIFETIME));
    }

    private Mono<Reservation> checkBudgetInPostgres(Reservation res, long budget, long hold) {
        return keys.spent(res.key().id(), res.month())
                .onErrorMap(e -> AccessException.budgetUnknown())
                .map(usd -> {
                    if (nano(usd) + hold > budget) {
                        throw rejected("budget", AccessException.overBudget(res.key()));
                    }
                    return res;
                });
    }

    /** About 4 characters per token in English; good enough for a reservation that is corrected later. */
    static int estimateTokens(ChatCompletionRequest request) {
        long chars = request.messages().stream().mapToLong(m -> m.content() == null ? 0 : m.content().length()).sum();
        return (int) Math.min(Integer.MAX_VALUE / 2, chars / 4 + 4L * request.messages().size());
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private Mono<List<Long>> run(RedisScript<List> script, List<String> scriptKeys, Object... args) {
        List<String> strings = new ArrayList<>();
        for (Object a : args) {
            strings.add(a.toString());
        }
        return redis.execute(script, scriptKeys, strings)
                .<List<Long>>collect(ArrayList::new, (all, part) -> all.addAll((List<Long>) part))
                .timeout(config.redisTimeout());
    }

    private AccessException rejected(String reason, AccessException e) {
        meters.counter("llmgate.rejected", "reason", reason).increment();
        return e;
    }

    private void failedOpen(Throwable e) {
        meters.counter("llmgate.limiter.errors").increment();
        log.warn("Redis limiter unavailable: {}", e.toString());
    }

    private static Reservation withLimits(Reservation r, Limits limits) {
        return new Reservation(r.id(), r.key(), r.month(), r.promptTokens(), r.tokens(), r.held(), limits);
    }

    private static List<String> scriptKeys(Reservation r) {
        return List.of(redisKey("tpm", r.key()), spentKey(r), redisKey("holds", r.key()));
    }

    private static String spentKey(Reservation r) {
        return redisKey("spent", r.key()) + ":" + r.month();
    }

    /** {id} in braces keeps one key's entries on the same Redis Cluster node, which scripts require. */
    private static String redisKey(String what, ApiKey key) {
        return "llmgate:limit:{" + key.id() + "}:" + what;
    }

    private static long nano(BigDecimal usd) {
        return usd.multiply(NANO).setScale(0, java.math.RoundingMode.HALF_UP).longValueExact();
    }

    @SuppressWarnings("rawtypes")
    private static RedisScript<List> script(String name) {
        return RedisScript.of(new ClassPathResource("redis/" + name + ".lua"), List.class);
    }
}
