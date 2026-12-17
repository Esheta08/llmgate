package dev.llmgate;

import java.time.Duration;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.netty.http.server.HttpServerResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Retries, fallbacks, circuit breakers and chaos, against fake providers whose answers each test scripts.
 * Chain under test (from application.yml): gpt-oss-20b (groq) → gemini-flash-lite (gemini) → llama3.2:1b (ollama).
 */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ResilienceIntegrationTest {

    /** Statuses each fake provider returns for its next calls; when empty, {@link #defaultStatus}. */
    static final Map<String, Deque<Integer>> script = new ConcurrentHashMap<>();
    static final Map<String, Integer> defaultStatus = new ConcurrentHashMap<>();
    static final Map<String, AtomicInteger> hits = new ConcurrentHashMap<>();
    /** Groq stream behaviour: ok | errorBeforeToken | errorAfterToken. */
    static volatile String groqStream = "ok";

    static int next(String provider) {
        hits.computeIfAbsent(provider, k -> new AtomicInteger()).incrementAndGet();
        Integer s = script.getOrDefault(provider, new ConcurrentLinkedDeque<>()).pollFirst();
        return s != null ? s : defaultStatus.getOrDefault(provider, 200);
    }

    static int hits(String provider) {
        return hits.getOrDefault(provider, new AtomicInteger()).get();
    }

    static Mono<Void> json(HttpServerResponse res, int status, String ok) {
        String body = status == 200 ? ok : "{\"error\":{\"message\":\"fake " + status + "\"}}";
        return res.status(status).header("Content-Type", "application/json").sendString(Mono.just(body)).then();
    }

    static Mono<Void> sse(HttpServerResponse res, String... data) {
        return res.header("Content-Type", "text/event-stream")
                .sendString(Flux.just(data).map(d -> "data: " + d + "\n\n")).then();
    }

    static final String G = "{\"id\":\"g1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"openai/gpt-oss-20b\",";

    static final DisposableServer fake = HttpServer.create().port(0)
            .route(r -> r
                    .post("/groq/chat/completions", (req, res) -> req.receive().aggregate().asString().flatMap(body -> {
                        int status = next("groq");
                        if (status == 200 && body.contains("\"stream\":true")) {
                            String role = G + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}";
                            String hi = G + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi \"},\"finish_reason\":null}]}";
                            String error = "{\"error\":{\"message\":\"model overloaded\"}}";
                            return switch (groqStream) {
                                case "errorBeforeToken" -> sse(res, role, error);
                                case "errorAfterToken" -> sse(res, role, hi, error);
                                default -> sse(res, role, hi, G + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}",
                                        G + "\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}", "[DONE]");
                            };
                        }
                        return json(res, status, """
                                {"id":"c","object":"chat.completion","created":1,"model":"openai/gpt-oss-20b",
                                 "choices":[{"index":0,"message":{"role":"assistant","content":"from groq"},"finish_reason":"stop"}],
                                 "usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}""");
                    }))
                    .route(req -> req.uri().startsWith("/gemini/models/"), (req, res) -> req.receive().aggregate().asString()
                            .defaultIfEmpty("").flatMap(body -> {
                                int status = next("gemini");
                                if (status == 200 && req.uri().contains("streamGenerateContent")) {
                                    return sse(res, "{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"from gemini\"}]},"
                                            + "\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":2}}");
                                }
                                return json(res, status, """
                                        {"candidates":[{"content":{"role":"model","parts":[{"text":"from gemini"}]},"finishReason":"STOP"}],
                                         "usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":2},"modelVersion":"gemini-lite"}""");
                            }))
                    .post("/ollama/api/chat", (req, res) -> req.receive().then(Mono.defer(() -> json(res, next("ollama"), """
                            {"model":"llama3.2:1b","message":{"role":"assistant","content":"from ollama"},"done":true,
                             "done_reason":"stop","prompt_eval_count":1,"eval_count":1}""")))))
            .bindNow();

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        String base = "http://localhost:" + fake.port();
        registry.add("llmgate.providers.ollama.base-url", () -> base + "/ollama");
        registry.add("llmgate.cache.enabled", () -> "false"); // CacheIntegrationTest covers the cache
        registry.add("llmgate.providers.groq.base-url", () -> base + "/groq");
        registry.add("llmgate.providers.groq.api-key", () -> "k");
        registry.add("llmgate.providers.gemini.base-url", () -> base + "/gemini");
        registry.add("llmgate.providers.gemini.api-key", () -> "k");
        registry.add("llmgate.resilience.retry.max-retries", () -> "1");
        registry.add("llmgate.resilience.retry.initial-backoff", () -> "10ms");
        // small numbers so a test can trip a breaker with a handful of calls
        registry.add("llmgate.resilience.circuit-breaker.sliding-window-size", () -> "4");
        registry.add("llmgate.resilience.circuit-breaker.minimum-calls", () -> "3");
        registry.add("llmgate.resilience.circuit-breaker.open-duration", () -> "60s");
        registry.add("llmgate.chaos.enabled", () -> "true");
        registry.add("llmgate.request-log.flush-interval", () -> "100ms");
    }

    @AfterAll
    static void stopFake() {
        fake.disposeNow();
    }

    @Value("${local.server.port}")
    int port;
    @Autowired
    DatabaseClient db;

    WebTestClient client;

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToServer().baseUrl("http://localhost:" + port).responseTimeout(Duration.ofSeconds(20)).build();
        script.clear();
        defaultStatus.clear();
        hits.clear();
        groqStream = "ok";
        client.post().uri("/admin/circuits/reset").exchange().expectStatus().isOk();
        client.delete().uri("/admin/chaos").exchange().expectStatus().isOk();
    }

    static void groqWill(Integer... statuses) {
        script.put("groq", new ConcurrentLinkedDeque<>(List.of(statuses)));
    }

    WebTestClient.ResponseSpec ask(String model) {
        return client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"" + model + "\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}").exchange();
    }

    Map<String, Object> row(String requestId) {
        return await().atMost(Duration.ofSeconds(10)).until(() -> db.sql("SELECT * FROM request_log WHERE id = :id")
                .bind("id", java.util.UUID.fromString(requestId)).fetch().all().collectList().block(), l -> !l.isEmpty()).get(0);
    }

    @Test
    void transientErrorIsRetriedOnTheSameModel() {
        groqWill(503);
        ask("gpt-oss-20b").expectStatus().isOk()
                .expectHeader().valueEquals("X-LLMGate-Model", "gpt-oss-20b")
                .expectHeader().valueEquals("X-LLMGate-Attempts", "2")
                .expectHeader().doesNotExist("X-LLMGate-Fallback-From")
                .expectBody().jsonPath("$.choices[0].message.content").isEqualTo("from groq");
        assertThat(hits("groq")).isEqualTo(2);
        assertThat(hits("gemini")).isZero();
    }

    @Test
    void rateLimitGoesStraightToTheFallbackWithoutRetrying() {
        groqWill(429);
        String id = ask("gpt-oss-20b").expectStatus().isOk()
                .expectHeader().valueEquals("X-LLMGate-Model", "gemini-flash-lite")
                .expectHeader().valueEquals("X-LLMGate-Fallback-From", "gpt-oss-20b")
                .expectHeader().valueEquals("X-LLMGate-Provider", "gemini")
                .expectBody(String.class).returnResult().getResponseHeaders().getFirst("X-LLMGate-Request-Id");
        assertThat(hits("groq")).isEqualTo(1); // no retry into a rate limit

        Map<String, Object> row = row(id);
        assertThat(row).containsEntry("model_id", "gemini-flash-lite").containsEntry("provider", "gemini")
                .containsEntry("fallback_from", "gpt-oss-20b").containsEntry("attempts", 2).containsEntry("outcome", "success");
        assertThat((String) row.get("attempt_detail")).startsWith("gpt-oss-20b:error(rate_limit_exceeded,")
                .contains("gemini-flash-lite:success(");
    }

    @Test
    void persistentOutageRetriesOnceThenFallsBack() {
        groqWill(503, 503);
        ask("gpt-oss-20b").expectStatus().isOk()
                .expectHeader().valueEquals("X-LLMGate-Model", "gemini-flash-lite")
                .expectHeader().valueEquals("X-LLMGate-Attempts", "3");
        assertThat(hits("groq")).isEqualTo(2);
    }

    @Test
    void badRequestIsNeitherRetriedNorFailedOver() {
        groqWill(400);
        ask("gpt-oss-20b").expectStatus().isBadRequest();
        assertThat(hits("groq")).isEqualTo(1);
        assertThat(hits("gemini")).isZero();
    }

    @Test
    void whenEveryModelFailsTheErrorListsEachAttempt() {
        defaultStatus.put("groq", 503);
        defaultStatus.put("gemini", 503);
        defaultStatus.put("ollama", 503);
        ask("gpt-oss-20b").expectStatus().isEqualTo(502)
                .expectBody().jsonPath("$.error.message").value(m -> assertThat((String) m)
                        .startsWith("All models in the fallback chain failed")
                        .contains("gpt-oss-20b:error(provider_error").contains("gemini-flash-lite:error(provider_error")
                        .contains("llama3.2:1b:error(provider_error"));
        assertThat(hits("groq") + hits("gemini") + hits("ollama")).isEqualTo(6); // 3 models x (1 call + 1 retry)
    }

    @Test
    void clientCanTurnFallbackOff() {
        groqWill(429);
        client.post().uri("/v1/chat/completions").header("X-LLMGate-Fallback", "off").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"gpt-oss-20b\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange().expectStatus().isEqualTo(429);
        assertThat(hits("gemini")).isZero();
    }

    @Test
    void circuitOpensAfterRepeatedFailuresAndStopsCallingTheProvider() {
        defaultStatus.put("groq", 503);
        for (int i = 0; i < 2; i++) {
            ask("gpt-oss-20b").expectStatus().isOk().expectHeader().valueEquals("X-LLMGate-Model", "gemini-flash-lite");
        }
        int groqCallsSoFar = hits("groq");
        assertThat(groqCallsSoFar).isBetween(3, 4); // breaker opened after 3 failed calls (minimum-calls)

        client.get().uri("/admin/circuits").exchange().expectStatus().isOk()
                .expectBody().jsonPath("$[?(@.name=='groq:openai/gpt-oss-20b')].state").isEqualTo("OPEN");

        for (int i = 0; i < 3; i++) {
            ask("gpt-oss-20b").expectStatus().isOk()
                    .expectHeader().valueEquals("X-LLMGate-Model", "gemini-flash-lite")
                    .expectHeader().valueEquals("X-LLMGate-Attempts", "2"); // circuit_open (instant) + gemini
        }
        assertThat(hits("groq")).isEqualTo(groqCallsSoFar); // the open circuit kept traffic away from groq
    }

    @Test
    void streamFailsOverInvisiblyWhenTheProviderFailsBeforeTheFirstToken() {
        groqStream = "errorBeforeToken";
        String raw = client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"gpt-oss-20b\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange().expectStatus().isOk()
                .expectHeader().valueEquals("X-LLMGate-Fallback-From", "gpt-oss-20b")
                .expectHeader().valueEquals("X-LLMGate-Model", "gemini-flash-lite")
                .expectBody(String.class).returnResult().getResponseBody();
        assertThat(raw).contains("from gemini").doesNotContain("overloaded").doesNotContain("\"error\"").contains("[DONE]");
        assertThat(raw.split("\"role\":\"assistant\"", -1)).hasSize(2); // exactly one role chunk
    }

    @Test
    void streamErrorAfterTheFirstTokenCannotFailOver() {
        groqStream = "errorAfterToken";
        String raw = client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"gpt-oss-20b\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange().expectStatus().isOk()
                .expectBody(String.class).returnResult().getResponseBody();
        assertThat(raw).contains("Hi ").contains("model overloaded").doesNotContain("[DONE]");
        assertThat(hits("gemini")).isZero();
    }

    @Test
    void chaosInjectsFailuresWithoutCallingTheRealProvider() {
        client.put().uri("/admin/chaos/groq").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"errorRate\":1.0,\"status\":503}").exchange().expectStatus().isOk();
        ask("gpt-oss-20b").expectStatus().isOk().expectHeader().valueEquals("X-LLMGate-Model", "gemini-flash-lite");
        assertThat(hits("groq")).isZero();

        client.delete().uri("/admin/chaos/groq").exchange().expectStatus().isOk();
        client.post().uri("/admin/circuits/reset").exchange().expectStatus().isOk();
        ask("gpt-oss-20b").expectStatus().isOk().expectHeader().valueEquals("X-LLMGate-Model", "gpt-oss-20b");
    }
}
