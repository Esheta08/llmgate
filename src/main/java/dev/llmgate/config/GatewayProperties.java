package dev.llmgate.config;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Typed view of the {@code llmgate.*} settings in application.yml. */
@ConfigurationProperties(prefix = "llmgate")
public record GatewayProperties(
        String defaultModel,
        double usdToInr,
        Map<String, Provider> providers,
        List<ModelEntry> models,
        RequestLog requestLog,
        Resilience resilience,
        Cache cache,
        Routing routing,
        Access access) {

    public GatewayProperties {
        providers = providers == null ? Map.of() : providers;
        models = models == null ? List.of() : models;
        requestLog = requestLog == null ? new RequestLog(10_000, 200, Duration.ofMillis(500)) : requestLog;
        resilience = resilience == null ? Resilience.DEFAULTS : resilience;
        routing = routing == null ? new Routing(null) : routing;
        access = access == null ? new Access(false, null, null, null, 0) : access;
        cache = cache == null ? new Cache(false, 1.0, null, null) : cache;
    }

    /** API keys, rate limits and budgets (see application.yml). */
    public record Access(boolean enabled, String adminKey, Duration keyCacheTtl, Duration redisTimeout,
            int defaultAnswerTokens) {

        public Access {
            keyCacheTtl = keyCacheTtl == null ? Duration.ofSeconds(30) : keyCacheTtl;
            redisTimeout = redisTimeout == null ? Duration.ofMillis(200) : redisTimeout;
            defaultAnswerTokens = defaultAnswerTokens <= 0 ? 1000 : defaultAnswerTokens;
        }

        /** Keeps the admin key out of logs. */
        @Override
        public String toString() {
            return "Access[enabled=" + enabled + "]";
        }
    }

    /** Model "auto": catalog ids from cheapest to strongest. Empty = "auto" is not offered. */
    public record Routing(List<String> auto) {

        public Routing {
            auto = auto == null ? List.of() : List.copyOf(auto);
        }
    }

    /** The response cache (see application.yml). */
    public record Cache(boolean enabled, double maxTemperature, Exact exact, Semantic semantic) {

        public Cache {
            exact = exact == null ? new Exact(Duration.ofHours(24), Duration.ofMillis(100)) : exact;
            semantic = semantic == null ? new Semantic(false, 0.88, Duration.ofHours(24), "nomic-embed-text",
                    "search_query: ", 2000, Duration.ofSeconds(2), Duration.ofMinutes(10)) : semantic;
        }

        public record Exact(Duration ttl, Duration timeout) {
        }

        public record Semantic(boolean enabled, double threshold, Duration ttl, String embeddingModel,
                String queryPrefix, int maxPromptChars, Duration embedTimeout, Duration purgeInterval) {

            public Semantic {
                queryPrefix = queryPrefix == null ? "" : queryPrefix;
            }
        }
    }

    /** Retries and circuit breakers (see application.yml for what each number means). */
    public record Resilience(Retry retry, CircuitBreaker circuitBreaker, int maxConcurrentRequests) {

        static final Resilience DEFAULTS = new Resilience(null, null, 0);

        public Resilience {
            maxConcurrentRequests = maxConcurrentRequests <= 0 ? 1000 : maxConcurrentRequests;
            retry = retry == null ? new Retry(1, Duration.ofMillis(300), Duration.ofSeconds(2)) : retry;
            circuitBreaker = circuitBreaker == null
                    ? new CircuitBreaker(20, 5, 50, Duration.ofSeconds(25), 80, Duration.ofSeconds(30), 2)
                    : circuitBreaker;
        }

        public record Retry(int maxRetries, Duration initialBackoff, Duration maxBackoff) {
        }

        public record CircuitBreaker(int slidingWindowSize, int minimumCalls, float failureRateThreshold,
                Duration slowCallDuration, float slowCallRateThreshold, Duration openDuration, int halfOpenCalls) {
        }
    }

    /** How request rows are buffered before being written to Postgres. */
    public record RequestLog(int queueCapacity, int batchSize, Duration flushInterval) {
    }

    public Provider provider(String name) {
        Provider p = providers.get(name);
        if (p == null) {
            throw new IllegalStateException("No llmgate.providers." + name + " section in application.yml");
        }
        return p;
    }

    /** Connection settings for one provider. apiKey is empty for providers that need none (Ollama). */
    public record Provider(String baseUrl, String apiKey, Duration timeout) {

        public Provider {
            timeout = timeout == null ? Duration.ofSeconds(60) : timeout;
        }

        public boolean hasApiKey() {
            return apiKey != null && !apiKey.isBlank();
        }
    }

    /** One entry of the model catalog. {@code fallbacks} are other catalog ids, tried in order. */
    public record ModelEntry(
            String id,
            String provider,
            String upstreamModel,
            double inputUsdPerMtok,
            double outputUsdPerMtok,
            List<String> fallbacks) {

        public ModelEntry {
            fallbacks = fallbacks == null ? List.of() : List.copyOf(fallbacks);
        }
    }
}
