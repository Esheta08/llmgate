package dev.llmgate.cache;

import java.time.Duration;

import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;

import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

/** Layer 1: identical requests, in Redis. A lookup is one GET (about 1 ms). */
@Component
public class ExactCache {

    static final String PREFIX = "llmgate:cache:exact:";

    private final ReactiveStringRedisTemplate redis;
    private final JsonMapper json;

    public ExactCache(ReactiveStringRedisTemplate redis, JsonMapper json) {
        this.redis = redis;
        this.json = json;
    }

    /** Empty on a miss. Errors (Redis down, slow) are left to the caller, which treats them as a miss. */
    public Mono<CachedAnswer> get(String key) {
        return redis.opsForValue().get(PREFIX + key).map(s -> json.readValue(s, CachedAnswer.class));
    }

    public Mono<Boolean> put(String key, CachedAnswer answer, Duration ttl) {
        return redis.opsForValue().set(PREFIX + key, json.writeValueAsString(answer), ttl);
    }

    /** Deletes every exact entry (SCAN, not KEYS, so Redis isn't blocked). Returns how many. */
    public Mono<Long> clear() {
        return redis.scan(org.springframework.data.redis.core.ScanOptions.scanOptions().match(PREFIX + "*").count(500).build())
                .buffer(500)
                .concatMap(keys -> redis.delete(keys.toArray(String[]::new)))
                .reduce(0L, Long::sum);
    }

    public Mono<Long> size() {
        return redis.scan(org.springframework.data.redis.core.ScanOptions.scanOptions().match(PREFIX + "*").count(500).build())
                .count();
    }
}
