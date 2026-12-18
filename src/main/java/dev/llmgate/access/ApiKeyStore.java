package dev.llmgate.access;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.time.YearMonth;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;

import dev.llmgate.config.GatewayProperties;
import io.r2dbc.spi.Readable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * API keys and their monthly usage, in Postgres.
 * <p>
 * Only a SHA-256 of each key is stored, so a leaked database doesn't leak usable keys. A slow password hash
 * (bcrypt) isn't needed: the keys are 256 random bits, so there is nothing to guess.
 * Valid keys are remembered in memory for a short time, so a request normally costs no query.
 */
@Component
public class ApiKeyStore {

    private static final Logger log = LoggerFactory.getLogger(ApiKeyStore.class);
    private static final String PREFIX = "llmg_";
    private static final Pattern FORMAT = Pattern.compile("llmg_[A-Za-z0-9_-]{43}");
    private static final String COLUMNS = "id, name, key_prefix, rpm, tpm, monthly_budget_usd, created_at, revoked_at";

    /** A key plus what it used this month. */
    public record WithUsage(ApiKey key, long requests, long tokens, BigDecimal spentUsd) {
    }

    /** The only moment the secret exists outside the client. */
    public record Created(ApiKey key, String secret) {
    }

    private record Cached(ApiKey key, long atNanos) {
    }

    private final DatabaseClient db;
    private final long ttlNanos;
    private final SecureRandom random = new SecureRandom();
    private final Map<String, Cached> known = new ConcurrentHashMap<>(); // by hash; valid keys only, so it can't be flooded

    public ApiKeyStore(DatabaseClient db, GatewayProperties props) {
        this.db = db;
        this.ttlNanos = props.access().keyCacheTtl().toNanos();
    }

    /** The key's owner; empty if it is unknown or revoked; an error if Postgres is needed and down. */
    public Mono<ApiKey> authenticate(String secret) {
        if (secret == null || !FORMAT.matcher(secret).matches()) {
            return Mono.empty(); // not one of ours: don't bother the database
        }
        String hash = sha256(secret);
        Cached c = known.get(hash);
        if (c != null && System.nanoTime() - c.atNanos < ttlNanos) {
            return Mono.just(c.key);
        }
        return db.sql("SELECT " + COLUMNS + " FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL")
                .bind(0, hash).map(ApiKeyStore::key).one()
                .doOnNext(k -> known.put(hash, new Cached(k, System.nanoTime())))
                .switchIfEmpty(Mono.fromRunnable(() -> known.remove(hash)))
                .onErrorResume(e -> {
                    if (c == null) {
                        return Mono.error(e);
                    }
                    log.warn("Postgres unavailable, accepting key {} from memory: {}", c.key.id(), e.toString());
                    return Mono.just(c.key);
                });
    }

    public Mono<Created> create(String name, Integer rpm, Integer tpm, BigDecimal budget) {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        String secret = PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        byte[] id = new byte[6];
        random.nextBytes(id);
        var sql = db.sql("INSERT INTO api_keys (id, name, key_hash, key_prefix, rpm, tpm, monthly_budget_usd) "
                        + "VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING " + COLUMNS)
                .bind(0, "key_" + HexFormat.of().formatHex(id)).bind(1, name).bind(2, sha256(secret))
                .bind(3, secret.substring(0, 10));
        return bindLimits(sql, 4, rpm, tpm, budget).map(ApiKeyStore::key).one().map(k -> new Created(k, secret));
    }

    /** Replaces all three limits. Empty if there is no such active key. */
    public Mono<ApiKey> setLimits(String id, Integer rpm, Integer tpm, BigDecimal budget) {
        return bindLimits(db.sql("UPDATE api_keys SET rpm = $1, tpm = $2, monthly_budget_usd = $3 "
                + "WHERE id = $4 AND revoked_at IS NULL RETURNING " + COLUMNS), 0, rpm, tpm, budget)
                .bind(3, id).map(ApiKeyStore::key).one().doOnNext(k -> forget(id));
    }

    /** Effective at once here, and within the cache TTL on other gateway instances. Rows are kept for reports. */
    public Mono<ApiKey> revoke(String id) {
        return db.sql("UPDATE api_keys SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL RETURNING " + COLUMNS)
                .bind(0, id).map(ApiKeyStore::key).one().doOnNext(k -> forget(id));
    }

    public Flux<WithUsage> list(YearMonth month) {
        return db.sql("SELECT k.*, u.requests, u.tokens, u.spent_usd FROM api_keys k "
                        + "LEFT JOIN api_key_usage u ON u.key_id = k.id AND u.month = $1 ORDER BY k.created_at")
                .bind(0, month.toString())
                .map(r -> new WithUsage(key(r), zero(r.get("requests", Long.class)), zero(r.get("tokens", Long.class)),
                        r.get("spent_usd", BigDecimal.class) == null ? BigDecimal.ZERO : r.get("spent_usd", BigDecimal.class)))
                .all();
    }

    public Mono<BigDecimal> spent(String id, YearMonth month) {
        return db.sql("SELECT spent_usd FROM api_key_usage WHERE key_id = $1 AND month = $2")
                .bind(0, id).bind(1, month.toString()).map(r -> r.get(0, BigDecimal.class)).one()
                .defaultIfEmpty(BigDecimal.ZERO);
    }

    public Mono<Long> addUsage(String id, YearMonth month, long requests, long tokens, BigDecimal usd) {
        return db.sql("INSERT INTO api_key_usage (key_id, month, requests, tokens, spent_usd) VALUES ($1, $2, $3, $4, $5) "
                        + "ON CONFLICT (key_id, month) DO UPDATE SET requests = api_key_usage.requests + excluded.requests, "
                        + "tokens = api_key_usage.tokens + excluded.tokens, spent_usd = api_key_usage.spent_usd + excluded.spent_usd")
                .bind(0, id).bind(1, month.toString()).bind(2, requests).bind(3, tokens).bind(4, usd).fetch().rowsUpdated();
    }

    private void forget(String id) {
        known.values().removeIf(c -> c.key.id().equals(id));
    }

    private static DatabaseClient.GenericExecuteSpec bindLimits(DatabaseClient.GenericExecuteSpec sql, int from,
            Integer rpm, Integer tpm, BigDecimal budget) {
        sql = rpm == null ? sql.bindNull(from, Integer.class) : sql.bind(from, rpm);
        sql = tpm == null ? sql.bindNull(from + 1, Integer.class) : sql.bind(from + 1, tpm);
        return budget == null ? sql.bindNull(from + 2, BigDecimal.class) : sql.bind(from + 2, budget);
    }

    private static ApiKey key(Readable r) {
        return new ApiKey(r.get("id", String.class), r.get("name", String.class), r.get("key_prefix", String.class),
                r.get("rpm", Integer.class), r.get("tpm", Integer.class), r.get("monthly_budget_usd", BigDecimal.class),
                r.get("created_at", Instant.class), r.get("revoked_at", Instant.class));
    }

    private static long zero(Long n) {
        return n == null ? 0 : n;
    }

    static String sha256(String s) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
