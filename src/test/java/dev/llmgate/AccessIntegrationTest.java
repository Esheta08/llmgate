package dev.llmgate;

import java.math.BigDecimal;
import java.net.URI;
import java.time.Duration;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.client.WebClient;

import dev.llmgate.access.AccessException;
import dev.llmgate.access.ApiKey;
import dev.llmgate.access.ApiKeyStore;
import dev.llmgate.access.Limits;
import dev.llmgate.access.UsageLedger;
import dev.llmgate.access.UsageLimiter;
import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatMessage;
import dev.llmgate.config.GatewayProperties;
import dev.llmgate.cost.CostCalculator;
import dev.llmgate.routing.ModelRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.awaitility.Awaitility.await;

/** API keys, rate limits and budgets, through the real HTTP API with real Redis and Postgres. */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class AccessIntegrationTest {

    static final String ADMIN = "test-admin-key-0123456789abcdef";
    /** One answer of gpt-oss-20b from the fake: 100 prompt + 1000 completion tokens. */
    static final double COST = 100 * 0.075e-6 + 1000 * 0.30e-6;

    static final DisposableServer fake = HttpServer.create().port(0)
            .route(r -> r
                    .post("/groq/chat/completions", (req, res) -> req.receive().aggregate().asString().flatMap(body -> {
                        String usage = "\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":1000,\"total_tokens\":1100}";
                        if (body.contains("\"stream\":true")) {
                            String chunk = "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
                                    + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + "word ".repeat(80) + "\"},\"finish_reason\":null}]}\n\n";
                            return res.header("Content-Type", "text/event-stream")
                                    .sse().sendString(Flux.interval(Duration.ZERO, Duration.ofMillis(50)).map(i -> chunk)).then();
                        }
                        return res.header("Content-Type", "application/json").sendString(Mono.just(
                                "{\"id\":\"c\",\"object\":\"chat.completion\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,"
                                        + "\"message\":{\"role\":\"assistant\",\"content\":\"hi\"},\"finish_reason\":\"stop\"}]," + usage + "}")
                                .delayElement(Duration.ofMillis(body.contains("slow") ? 400 : 0))).then();
                    }))
                    .post("/ollama/api/chat", (req, res) -> res.header("Content-Type", "application/json").sendString(Mono.just(
                            "{\"model\":\"llama3.2:1b\",\"message\":{\"role\":\"assistant\",\"content\":\"local\"},\"done\":true,"
                                    + "\"done_reason\":\"stop\",\"prompt_eval_count\":5,\"eval_count\":5}"))))
            .bindNow();

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        String base = "http://localhost:" + fake.port();
        registry.add("llmgate.access.enabled", () -> "true");
        registry.add("llmgate.access.admin-key", () -> ADMIN);
        registry.add("llmgate.access.redis-timeout", () -> "2s"); // slow CI must not look like a Redis outage
        registry.add("llmgate.providers.ollama.base-url", () -> base + "/ollama");
        registry.add("llmgate.providers.groq.base-url", () -> base + "/groq");
        registry.add("llmgate.providers.groq.api-key", () -> "k");
        registry.add("llmgate.providers.gemini.api-key", () -> "");
        registry.add("llmgate.cache.semantic.enabled", () -> "false");
        registry.add("llmgate.request-log.flush-interval", () -> "100ms");
    }

    @AfterAll
    static void stop() {
        fake.disposeNow();
    }

    record Key(String id, String secret) {
    }

    @Value("${local.server.port}")
    int port;
    @Autowired
    DatabaseClient db;
    @Autowired
    ReactiveStringRedisTemplate redis;
    @Autowired
    ApiKeyStore store;
    @Autowired
    UsageLedger ledger;
    @Autowired
    ModelRegistry registry;
    @Autowired
    CostCalculator costs;
    @Autowired
    GatewayProperties props;
    WebTestClient web;

    @BeforeEach
    void client() {
        web = WebTestClient.bindToServer().baseUrl("http://localhost:" + port).responseTimeout(Duration.ofSeconds(20)).build();
    }

    // ---- keys ----

    @Test
    void everythingButActuatorNeedsAKey() {
        for (String path : List.of("/v1/models", "/v1/usage", "/", "/no/such/page")) {
            web.get().uri(path).exchange().expectStatus().isUnauthorized()
                    .expectHeader().valueEquals("WWW-Authenticate", "Bearer")
                    .expectBody().jsonPath("$.error.code").isEqualTo("invalid_api_key");
        }
        web.get().uri("/v1/models").header("Authorization", "Bearer llmg_" + "x".repeat(43)).exchange().expectStatus().isUnauthorized();
        web.get().uri("/v1/models").header("Authorization", "Bearer " + ADMIN).exchange().expectStatus().isUnauthorized();
        web.get().uri("/v1/models").header("Authorization", "Bearer " + newKey(null, null, null).secret).exchange().expectStatus().isOk();
        web.get().uri("/actuator/health").exchange().expectStatus().isOk();
    }

    @Test
    void adminNeedsTheAdminKeyHoweverThePathIsSpelled() {
        String apiKey = newKey(null, null, null).secret;
        for (String path : List.of("/admin/keys", "/admin/circuits", "/%61dmin/keys", "/admin;x=1/keys", "//admin/keys",
                "/admin//keys", "/admin/keys/", "/v1/../admin/keys", "/v1/%2e%2e/admin/keys", "/actuator/../admin/keys", "/ADMIN/keys")) {
            for (String secret : List.of("", "Bearer " + apiKey, "Bearer wrong")) {
                int status = web.get().uri(URI.create("http://localhost:" + port + path)).header("Authorization", secret)
                        .exchange().returnResult(String.class).getStatus().value();
                assertThat(status).as(path + " with '" + secret.split("_")[0] + "'").isIn(400, 401, 404);
            }
        }
        web.get().uri("/admin/circuits").header("Authorization", "Bearer " + ADMIN).exchange().expectStatus().isOk();
    }

    @Test
    void theSecretIsShownOnceAndStoredOnlyAsAHash() {
        Key k = newKey(5, null, null);
        assertThat(k.secret).matches("llmg_[A-Za-z0-9_-]{43}");
        String row = db.sql("SELECT row_to_json(api_keys)::text FROM api_keys WHERE id = $1").bind(0, k.id)
                .map(r -> r.get(0, String.class)).one().block();
        assertThat(row).doesNotContain(k.secret);
        String list = web.get().uri("/admin/keys").header("Authorization", "Bearer " + ADMIN).exchange().expectStatus().isOk()
                .expectBody(String.class).returnResult().getResponseBody();
        assertThat(list).contains(k.id).doesNotContain(k.secret);
    }

    @Test
    void aRevokedKeyStopsWorkingAtOnce() {
        Key k = newKey(null, null, null);
        assertThat(status(ask(k, "gpt-oss-20b", "before revoke"))).isEqualTo(200);
        web.delete().uri("/admin/keys/" + k.id).header("Authorization", "Bearer " + ADMIN).exchange().expectStatus().isOk();
        assertThat(status(ask(k, "gpt-oss-20b", "after revoke"))).isEqualTo(401);
        web.delete().uri("/admin/keys/" + k.id).header("Authorization", "Bearer " + ADMIN).exchange().expectStatus().isNotFound();
    }

    @Test
    void invalidLimitsAreRefused() {
        web.post().uri("/admin/keys").header("Authorization", "Bearer " + ADMIN).bodyValue(Map.of("name", "x", "rpm", 0))
                .exchange().expectStatus().isBadRequest();
        web.post().uri("/admin/keys").header("Authorization", "Bearer " + ADMIN).bodyValue(Map.of("name", "x", "monthlyBudgetUsd", -1))
                .exchange().expectStatus().isBadRequest();
    }

    // ---- requests per minute ----

    @Test
    void requestLimitAnswers429WithTheWaitAndIsLoggedAsRejected() {
        Key k = newKey(3, null, null);
        for (int left = 2; left >= 0; left--) {
            var r = ask(k, "gpt-oss-20b", "rpm " + left);
            assertThat(status(r)).isEqualTo(200);
            assertThat(r.getResponseHeaders().getFirst("x-ratelimit-limit-requests")).isEqualTo("3");
            assertThat(r.getResponseHeaders().getFirst("x-ratelimit-remaining-requests")).isEqualTo("" + left);
        }
        var r = ask(k, "gpt-oss-20b", "rpm over");
        assertThat(status(r)).isEqualTo(429);
        assertThat(r.getResponseBody()).contains("rate_limit_exceeded");
        assertThat(Integer.parseInt(r.getResponseHeaders().getFirst("Retry-After"))).isBetween(15, 20); // 3 a minute = 1 per 20 s

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(
                db.sql("SELECT count(*) FROM request_log WHERE api_key_id = $1 AND outcome = 'rejected' AND http_status = 429")
                        .bind(0, k.id).map(x -> x.get(0, Long.class)).one().block()).isEqualTo(1));
        assertThat(status(ask(newKey(3, null, null), "gpt-oss-20b", "other key"))).isEqualTo(200); // keys don't share buckets
    }

    @Test
    void parallelRequestsCannotSlipPastTheLimit() {
        Key k = newKey(10, null, null);
        List<Integer> codes = parallel(k, 40, "burst", null);
        // A slow run may refill one token (one per 6 s).
        assertThat(codes.stream().filter(c -> c == 200).count()).isBetween(10L, 11L);
        assertThat(codes.stream().filter(c -> c == 429).count()).isBetween(29L, 30L);
    }

    @Test
    void theBucketRefillsOverTime() throws InterruptedException {
        Key k = newKey(120, null, null); // 2 per second
        redis.opsForHash().putAll("llmgate:limit:{" + k.id + "}:rpm",
                Map.of("t", "0", "at", Long.toString(System.currentTimeMillis() + 200))).block();
        assertThat(status(ask(k, "gpt-oss-20b", "empty bucket"))).isEqualTo(429);
        Thread.sleep(1200);
        assertThat(status(ask(k, "gpt-oss-20b", "refilled"))).isEqualTo(200);
    }

    // ---- tokens per minute ----

    @Test
    void tokensAreReservedThenCorrectedToTheRealUsage() {
        Key k = newKey(null, 10_000, null);
        var r = ask(k, "gpt-oss-20b", "tokens", Map.of("max_tokens", 6000));
        assertThat(Integer.parseInt(r.getResponseHeaders().getFirst("x-ratelimit-remaining-tokens"))).isBetween(3900, 4000);
        // 1100 were really used: about 4900 come back (plus a few seconds' refill at 167/s)
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(tokensLeft(k)).isBetween(8800.0, 9900.0));
        // Three in parallel reserve 6000 each: only one fits, though all would fit after the fact.
        assertThat(parallel(k, 3, "slow", 6000)).containsExactlyInAnyOrder(200, 429, 429);
    }

    @Test
    void negativeMaxTokensIsNoRefundAndNoWayAroundTheBudget() {
        Map<String, Object> negative = Map.of("max_tokens", -1_000_000);
        var r = ask(newKey(null, 5000, null), "gpt-oss-20b", "negative", negative);
        assertThat(status(r)).isEqualTo(200);
        assertThat(Integer.parseInt(r.getResponseHeaders().getFirst("x-ratelimit-remaining-tokens"))).isLessThan(5000);
        assertThat(status(ask(newKey(null, null, "0"), "gpt-oss-20b", "negative, no money", negative))).isEqualTo(429);
    }

    // ---- budgets ----

    @Test
    void parallelRequestsCannotOverspend() {
        Key k = newKey(null, null, "0.001"); // three answers' worth
        List<Integer> codes = parallel(k, 15, "slow", 1000);
        assertThat(codes.stream().filter(c -> c == 200).count()).isBetween(2L, 3L);
        assertThat(codes.stream().filter(c -> c == 429).count()).isBetween(12L, 13L);
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(spent(k)).isPositive().isLessThanOrEqualTo(0.001));
    }

    @Test
    void anEmptyBudgetStopsPaidModelsButNotCacheHitsOrLocalModels() {
        Key k = newKey(null, null, "0.0007");
        assertThat(status(ask(k, "gpt-oss-20b", "budget first"))).isEqualTo(200);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(spent(k)).isCloseTo(COST, within(1e-8)));
        assertThat(status(ask(k, "gpt-oss-20b", "budget second"))).isEqualTo(200);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(spent(k)).isCloseTo(2 * COST, within(1e-8)));

        var over = ask(k, "gpt-oss-20b", "budget third");
        assertThat(status(over)).isEqualTo(429);
        assertThat(over.getResponseBody()).contains("insufficient_quota");
        assertThat(over.getResponseHeaders().getFirst("x-should-retry")).isEqualTo("false");
        assertThat(over.getResponseHeaders().getFirst("Retry-After")).isNull();

        var hit = ask(k, "gpt-oss-20b", "budget first");
        assertThat(status(hit)).isEqualTo(200);
        assertThat(hit.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("hit-exact");
        assertThat(status(ask(k, "llama3.2:1b", "budget local"))).isEqualTo(200);

        web.put().uri("/admin/keys/" + k.id + "/limits").header("Authorization", "Bearer " + ADMIN)
                .bodyValue(Map.of("monthlyBudgetUsd", 1)).exchange().expectStatus().isOk();
        assertThat(status(ask(k, "gpt-oss-20b", "budget third"))).isEqualTo(200); // raised: works at once
        web.get().uri("/v1/usage").header("Authorization", "Bearer " + k.secret).exchange().expectStatus().isOk()
                .expectBody().jsonPath("$.id").isEqualTo(k.id).jsonPath("$.monthlyBudgetUsd").isEqualTo(1);
    }

    @Test
    void aBudgetedKeyCannotUseModelsWithoutAPrice() {
        var r = ask(newKey(null, null, "1"), "groq/some/unlisted-model", "free ride");
        assertThat(status(r)).isEqualTo(403);
        assertThat(r.getResponseBody()).contains("model_not_allowed");
        assertThat(status(ask(newKey(null, null, null), "groq/some/unlisted-model", "no budget"))).isEqualTo(200);
    }

    @Test
    void hangingUpMidStreamIsStillCharged() {
        Key k = newKey(null, null, "1");
        WebClient.create("http://localhost:" + port).post().uri("/v1/chat/completions")
                .header("Authorization", "Bearer " + k.secret).contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("model", "gpt-oss-20b", "stream", true, "messages", List.of(Map.of("role", "user", "content", "hang up"))))
                .retrieve().bodyToFlux(String.class).take(5).blockLast(Duration.ofSeconds(10));
        // at least 3 chunks of 400 characters = 300 tokens at $0.30 per million
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(spent(k)).isGreaterThan(300 * 0.30e-6 * 0.99));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(redis.opsForZSet().size("llmgate:limit:{" + k.id + "}:hold-set").block()).isZero());
    }

    @Test
    void aHoldLeftByACrashedGatewayExpires() {
        Key k = newKey(null, null, "0.01");
        redis.opsForZSet().add("llmgate:limit:{" + k.id + "}:hold-set", "dead|10000000", 1).block(); // all of it, expired in 1970
        redis.opsForValue().set("llmgate:limit:{" + k.id + "}:held", "10000000").block();
        assertThat(status(ask(k, "gpt-oss-20b", "after a crash"))).isEqualTo(200);
        redis.opsForZSet().add("llmgate:limit:{" + k.id + "}:hold-set", "alive|10000000", 99999999999999.0).block();
        redis.opsForValue().increment("llmgate:limit:{" + k.id + "}:held", 10000000).block();
        assertThat(status(ask(k, "gpt-oss-20b", "hold in force"))).isEqualTo(429);
    }

    @Test
    void withoutRedisRateLimitsAreSkippedButBudgetsStillHold() {
        LettuceConnectionFactory nowhere = new LettuceConnectionFactory("localhost", 1);
        nowhere.afterPropertiesSet();
        nowhere.start();
        try {
            UsageLimiter limiter = new UsageLimiter(new ReactiveStringRedisTemplate(nowhere), ledger, costs, props, new SimpleMeterRegistry());
            Key k = newKey(1, 1, "0.001");
            ApiKey key = store.authenticate(k.secret).block();
            var request = new ChatCompletionRequest("gpt-oss-20b", List.of(new ChatMessage("user", "x")), null, null, 100, null, null);
            var plan = registry.plan("gpt-oss-20b", true);
            assertThat(limiter.admit(key).block()).isEqualTo(Limits.NONE);
            assertThat(limiter.admit(key).block()).isEqualTo(Limits.NONE); // rpm 1, but nobody can count
            assertThat(limiter.reserve(key, Limits.NONE, plan, request).block()).isNotNull();

            store.addUsage(k.id, YearMonth.now(ZoneOffset.UTC), 1, 1, new BigDecimal("0.001")).block();
            assertThatThrownBy(() -> limiter.reserve(key, Limits.NONE, plan, request).block())
                    .isInstanceOfSatisfying(AccessException.class, e -> assertThat(e.openAiCode()).isEqualTo("insufficient_quota"));
        } finally {
            nowhere.destroy();
        }
    }

    // ---- helpers ----

    Key newKey(Integer rpm, Integer tpm, String budget) {
        Map<String, Object> body = new HashMap<>(Map.of("name", "test"));
        if (rpm != null) {
            body.put("rpm", rpm);
        }
        if (tpm != null) {
            body.put("tpm", tpm);
        }
        if (budget != null) {
            body.put("monthlyBudgetUsd", new BigDecimal(budget));
        }
        Map<?, ?> r = web.post().uri("/admin/keys").header("Authorization", "Bearer " + ADMIN).bodyValue(body)
                .exchange().expectStatus().isCreated().expectBody(Map.class).returnResult().getResponseBody();
        return new Key((String) r.get("id"), (String) r.get("key"));
    }

    EntityExchangeResult<String> ask(Key k, String model, String prompt) {
        return ask(k, model, prompt, Map.of());
    }

    EntityExchangeResult<String> ask(Key k, String model, String prompt, Map<String, Object> extra) {
        return web.post().uri("/v1/chat/completions").header("Authorization", "Bearer " + k.secret)
                .contentType(MediaType.APPLICATION_JSON).bodyValue(body(model, prompt, extra))
                .exchange().expectBody(String.class).returnResult();
    }

    /** Status codes of n different prompts sent at once. */
    List<Integer> parallel(Key k, int n, String prompt, Integer maxTokens) {
        WebClient client = WebClient.create("http://localhost:" + port);
        return Flux.range(0, n).flatMap(i -> client.post().uri("/v1/chat/completions")
                .header("Authorization", "Bearer " + k.secret).contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body("gpt-oss-20b", prompt + " " + UUID.randomUUID(), maxTokens == null ? Map.of() : Map.of("max_tokens", maxTokens)))
                .exchangeToMono(r -> r.releaseBody().thenReturn(r.statusCode().value())), n)
                .collectList().block(Duration.ofSeconds(30));
    }

    static Map<String, Object> body(String model, String prompt, Map<String, Object> extra) {
        Map<String, Object> body = new HashMap<>(extra);
        body.put("model", model);
        body.put("messages", List.of(Map.of("role", "user", "content", prompt)));
        return body;
    }

    static int status(EntityExchangeResult<String> r) {
        return r.getStatus().value();
    }

    double spent(Key k) {
        return store.spent(k.id, YearMonth.now(ZoneOffset.UTC)).block().doubleValue();
    }

    double tokensLeft(Key k) {
        return Double.parseDouble((String) redis.opsForHash().get("llmgate:limit:{" + k.id + "}:tpm", "t").block());
    }
}
