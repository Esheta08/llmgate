package dev.llmgate.cache;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.Usage;
import dev.llmgate.config.GatewayProperties;
import dev.llmgate.routing.ModelRoute;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

/**
 * The cache in front of every model call: exact (Redis) first, then semantic (pgvector).
 * <p>
 * The cache must never make a request fail or noticeably slower: every lookup has a timeout, any cache
 * error counts as a miss, and storing happens in the background after the answer has been sent.
 * <p>
 * Metrics:
 * <pre>
 * llmgate_cache_lookups_total{layer=exact|semantic, result=hit|miss|error}
 * llmgate_cache_rejected_total{reason=word_swap}          (similar enough, but a look-alike question)
 * llmgate_cache_lookup_seconds{layer}                     (semantic includes the embedding)
 * llmgate_cache_similarity_percent{result=hit|miss}       (best match per semantic lookup: tune the threshold)
 * llmgate_cache_stores_total{layer, result=ok|error}
 * </pre>
 */
@Component
public class ResponseCache {

    private static final Logger log = LoggerFactory.getLogger(ResponseCache.class);

    /** Nearest stored prompts checked per semantic lookup. */
    static final int CANDIDATES = 3;

    /** Values of the X-LLMGate-Cache response header, the request_log "cache" column and the metric tag. */
    public static final String NONE = "none";
    public static final String MISS = "miss";
    public static final String REFRESH = "refresh";
    public static final String HIT_EXACT = "hit-exact";
    public static final String HIT_SEMANTIC = "hit-semantic";

    /** What a lookup found, plus what {@link #store} needs if it found nothing. */
    public static final class Lookup {
        private final String status;
        private final CachedAnswer answer;
        private final Double similarity;
        private final String modelId;
        private final String exactKey;
        private final CacheKeys.SemanticScope scope;
        private final float[] vector;

        private Lookup(String status, CachedAnswer answer, Double similarity, String modelId, String exactKey,
                CacheKeys.SemanticScope scope, float[] vector) {
            this.status = status;
            this.modelId = modelId;
            this.answer = answer;
            this.similarity = similarity;
            this.exactKey = exactKey;
            this.scope = scope;
            this.vector = vector;
        }

        static final Lookup NOT_USED = new Lookup(NONE, null, null, null, null, null, null);

        public String status() {
            return status;
        }

        public boolean isHit() {
            return answer != null;
        }

        public CachedAnswer answer() {
            return answer;
        }

        /** For semantic hits: how close the stored prompt was. For misses: the best candidate's score, if any. */
        public Double similarity() {
            return similarity;
        }

        Lookup with(String newStatus, CachedAnswer a, Double sim, float[] v) {
            return new Lookup(newStatus, a, sim, modelId, exactKey, scope, v);
        }
    }

    private final GatewayProperties.Cache config;
    private final CacheKeys keys;
    private final ExactCache exact;
    private final SemanticCache semantic;
    private final Embedder embedder;
    private final MeterRegistry meters;
    private final DistributionSummary similarityHit;
    private final DistributionSummary similarityMiss;

    public ResponseCache(GatewayProperties props, JsonMapper json, ExactCache exact, SemanticCache semantic,
            Embedder embedder, MeterRegistry meters) {
        this.config = props.cache();
        this.keys = new CacheKeys(json);
        this.exact = exact;
        this.semantic = semantic;
        this.embedder = embedder;
        this.meters = meters;
        this.similarityHit = similarity("hit");
        this.similarityMiss = similarity("miss");
    }

    /** Never fails and never empty: at worst, a miss. */
    public Mono<Lookup> lookup(ChatCompletionRequest request, ModelRoute primary, CacheMode mode) {
        if (!config.enabled() || mode == CacheMode.OFF
                || (request.temperature() != null && request.temperature() > config.maxTemperature())) {
            return Mono.just(Lookup.NOT_USED);
        }
        return Mono.fromCallable(() -> {
            String exactKey = keys.exact(request, primary.modelId());
            CacheKeys.SemanticScope scope = config.semantic().enabled() && mode != CacheMode.EXACT
                    ? keys.semantic(request, primary.modelId(), config.semantic().maxPromptChars())
                    : null;
            return new Lookup(mode == CacheMode.REFRESH ? REFRESH : MISS, null, null, primary.modelId(), exactKey, scope,
                    null);
        }).flatMap(base -> base.status.equals(REFRESH) ? Mono.just(base)
                : lookupExact(base).switchIfEmpty(Mono.defer(() -> lookupSemantic(base))));
    }

    private Mono<Lookup> lookupExact(Lookup base) {
        long start = System.nanoTime();
        return exact.get(base.exactKey)
                .timeout(config.exact().timeout())
                .map(a -> base.with(HIT_EXACT, a, null, null))
                .doOnNext(l -> count("exact", "hit", start))
                .doOnSuccess(l -> {
                    if (l == null) {
                        count("exact", "miss", start);
                    }
                })
                .onErrorResume(e -> {
                    count("exact", "error", start);
                    log.debug("Exact cache lookup failed, treating as a miss: {}", e.toString());
                    return Mono.empty();
                });
    }

    private Mono<Lookup> lookupSemantic(Lookup base) {
        if (base.scope == null) {
            return Mono.just(base);
        }
        long start = System.nanoTime();
        return embedder.embed(base.scope.prompt())
                // Several candidates: if the nearest is a look-alike (rejected), a real paraphrase may be next.
                .flatMap(vector -> semantic.nearest(embedder.model(), base.scope, vector, CANDIDATES).collectList()
                        .map(candidates -> {
                            Double best = candidates.isEmpty() ? null : candidates.get(0).similarity();
                            for (SemanticCache.Nearest n : candidates) {
                                if (n.similarity() < config.semantic().threshold()) {
                                    break; // nearest first: the rest are further away
                                }
                                if (PromptGuard.isWordSwap(base.scope.prompt(), n.prompt())) {
                                    Counter.builder("llmgate.cache.rejected")
                                            .description("Semantic matches refused because the prompts differ by a word swap")
                                            .tag("reason", "word_swap").register(meters).increment();
                                    continue;
                                }
                                similarityHit.record(100 * n.similarity());
                                semantic.markHit(n.id()).subscribe(x -> { }, e -> { });
                                // Later identical requests can then take the 1 ms path.
                                exact.put(base.exactKey, n.answer(), config.exact().ttl())
                                        .subscribe(x -> stored("exact", "ok"), e -> stored("exact", "error"));
                                return base.with(HIT_SEMANTIC, n.answer(), n.similarity(), vector);
                            }
                            if (best != null) {
                                similarityMiss.record(100 * best);
                            }
                            return base.with(MISS, null, best, vector);
                        }))
                .doOnNext(l -> count("semantic", l.isHit() ? "hit" : "miss", start))
                .onErrorResume(e -> {
                    count("semantic", "error", start);
                    log.warn("Semantic cache lookup failed, treating as a miss: {}", e.toString());
                    return Mono.just(base);
                });
    }

    /**
     * Stores a fresh answer in the background, if it is worth reusing: the model that was asked for
     * answered (a fallback's answer would otherwise be served as that model's for a day), and the answer
     * is complete (finish_reason "stop": not cut off by max_tokens or a content filter).
     */
    public void store(Lookup lookup, ModelRoute served, String content, String finishReason, Usage usage, Double costUsd) {
        if (!(MISS.equals(lookup.status) || REFRESH.equals(lookup.status))
                || !served.modelId().equals(lookup.modelId)
                || !"stop".equals(finishReason) || content == null || content.isBlank()) {
            return;
        }
        CachedAnswer answer = new CachedAnswer(content, finishReason, served.modelId(), served.provider().name(),
                served.upstreamModel(), usage == null ? null : usage.promptTokens(),
                usage == null ? null : usage.completionTokens(), costUsd, Instant.now().getEpochSecond());

        exact.put(lookup.exactKey, answer, config.exact().ttl())
                .subscribe(ok -> stored("exact", "ok"), e -> {
                    stored("exact", "error");
                    log.debug("Exact cache store failed: {}", e.toString());
                });
        if (lookup.scope != null) {
            Mono<float[]> vector = lookup.vector != null ? Mono.just(lookup.vector) : embedder.embed(lookup.scope.prompt());
            vector.flatMap(v -> semantic.insert(embedder.model(), lookup.scope, v, answer, config.semantic().ttl()))
                    .subscribe(n -> stored("semantic", "ok"), e -> {
                        stored("semantic", "error");
                        log.warn("Semantic cache store failed: {}", e.toString());
                    });
        }
    }

    public Mono<long[]> sizes() {
        return Mono.zip(exact.size().onErrorReturn(-1L), semantic.size().onErrorReturn(-1L))
                .map(t -> new long[] { t.getT1(), t.getT2() });
    }

    public Mono<long[]> clear() {
        return Mono.zip(exact.clear(), semantic.clear()).map(t -> new long[] { t.getT1(), t.getT2() });
    }

    private void count(String layer, String result, long startNanos) {
        Counter.builder("llmgate.cache.lookups").description("Cache lookups by layer and result")
                .tag("layer", layer).tag("result", result).register(meters).increment();
        Timer.builder("llmgate.cache.lookup").description("Time spent looking in the cache")
                .tag("layer", layer).publishPercentileHistogram()
                .register(meters).record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }

    private void stored(String layer, String result) {
        Counter.builder("llmgate.cache.stores").description("Answers written to the cache")
                .tag("layer", layer).tag("result", result).register(meters).increment();
    }

    private DistributionSummary similarity(String result) {
        return DistributionSummary.builder("llmgate.cache.similarity")
                .description("Similarity of the nearest stored prompt, per semantic lookup")
                .tag("result", result)
                // In percent: Micrometer's fixed buckets mishandle fractions (every 0..1 value landed in "le=1").
                .baseUnit("percent")
                .serviceLevelObjectives(50, 60, 70, 80, 85, 88, 90, 92, 94, 96, 98, 100)
                .register(meters);
    }
}
