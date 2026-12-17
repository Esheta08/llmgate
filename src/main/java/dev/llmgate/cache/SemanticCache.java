package dev.llmgate.cache;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;

import dev.llmgate.config.GatewayProperties;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

/**
 * Layer 2: prompts with the same meaning, in Postgres with pgvector. Finds the stored prompt nearest to
 * this one (cosine distance, {@code <=>}) among entries for the same model, system prompt, sampling
 * settings and guard key; the caller decides whether it is near enough.
 */
@Component
public class SemanticCache implements InitializingBean, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(SemanticCache.class);

    /** A stored prompt near this one and how similar it is (1 = same direction). */
    public record Nearest(UUID id, String prompt, CachedAnswer answer, double similarity) {
    }

    private static final String NEAREST = """
            SELECT id, prompt, answer::text AS answer, 1 - (embedding <=> $1::vector) AS similarity
            FROM semantic_cache
            WHERE embedding_model = $2 AND model_id = $3 AND context_hash = $4 AND guard_key = $5
              AND expires_at > now()
            ORDER BY embedding <=> $1::vector
            LIMIT $6
            """;

    private static final String INSERT = """
            INSERT INTO semantic_cache (id, expires_at, embedding_model, model_id, context_hash, guard_key, prompt,
                embedding, answer)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8::vector, $9::jsonb)
            """;

    private final DatabaseClient db;
    private final JsonMapper json;
    private final GatewayProperties.Cache.Semantic config;
    private Disposable purger;

    public SemanticCache(DatabaseClient db, JsonMapper json, GatewayProperties props) {
        this.db = db;
        this.json = json;
        this.config = props.cache().semantic();
    }

    /** The {@code limit} nearest stored prompts, nearest first. */
    public Flux<Nearest> nearest(String embeddingModel, CacheKeys.SemanticScope scope, float[] vector, int limit) {
        return db.sql(NEAREST)
                .bind(0, toLiteral(vector))
                .bind(1, embeddingModel)
                .bind(2, scope.modelId())
                .bind(3, scope.contextHash())
                .bind(4, scope.guardKey())
                .bind(5, limit)
                .map((row, meta) -> new Nearest(row.get("id", UUID.class), row.get("prompt", String.class),
                        json.readValue(row.get("answer", String.class), CachedAnswer.class),
                        row.get("similarity", Double.class)))
                .all();
    }

    public Mono<Long> insert(String embeddingModel, CacheKeys.SemanticScope scope, float[] vector, CachedAnswer answer,
            Duration ttl) {
        return db.sql(INSERT)
                .bind(0, UUID.randomUUID())
                .bind(1, Instant.now().plus(ttl))
                .bind(2, embeddingModel)
                .bind(3, scope.modelId())
                .bind(4, scope.contextHash())
                .bind(5, scope.guardKey())
                .bind(6, scope.prompt())
                .bind(7, toLiteral(vector))
                .bind(8, json.writeValueAsString(answer))
                .fetch().rowsUpdated();
    }

    public Mono<Long> markHit(UUID id) {
        return db.sql("UPDATE semantic_cache SET hits = hits + 1, last_hit_at = now() WHERE id = $1")
                .bind(0, id).fetch().rowsUpdated();
    }

    public Mono<Long> clear() {
        return db.sql("DELETE FROM semantic_cache").fetch().rowsUpdated();
    }

    public Mono<Long> size() {
        return db.sql("SELECT count(*) AS n FROM semantic_cache WHERE expires_at > now()")
                .map((row, meta) -> row.get("n", Long.class)).one();
    }

    /** pgvector's text form: [0.1,0.2,...]. Sent as text and cast in SQL, so no driver codec is needed. */
    static String toLiteral(float[] v) {
        StringBuilder sb = new StringBuilder(v.length * 12).append('[');
        for (int i = 0; i < v.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(v[i]);
        }
        return sb.append(']').toString();
    }

    /** Expired rows are already ignored by lookups; this just stops the table growing forever. */
    @Override
    public void afterPropertiesSet() {
        purger = Flux.interval(config.purgeInterval())
                .concatMap(t -> db.sql("DELETE FROM semantic_cache WHERE expires_at <= now()").fetch().rowsUpdated()
                        .doOnNext(n -> {
                            if (n > 0) {
                                log.info("Purged {} expired semantic cache entries", n);
                            }
                        })
                        .onErrorResume(e -> {
                            log.warn("Semantic cache purge failed: {}", e.toString());
                            return Mono.empty();
                        }))
                .subscribe();
    }

    @Override
    public void destroy() {
        if (purger != null) {
            purger.dispose();
        }
    }
}
