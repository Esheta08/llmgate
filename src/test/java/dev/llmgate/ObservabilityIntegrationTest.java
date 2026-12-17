package dev.llmgate;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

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

import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Every way a request can end produces exactly one request_log row (in real Postgres) and the right metrics. */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ObservabilityIntegrationTest {

    static volatile int groqStatus = 200;

    static final DisposableServer fake = HttpServer.create().port(0)
            .route(r -> r
                    .post("/ollama/api/chat", (req, res) -> req.receive().aggregate().asString().flatMap(body -> {
                        if (body.contains("\"stream\":true")) {
                            Flux<String> lines = body.contains("slow")
                                    ? Flux.interval(Duration.ofMillis(50)).take(100)
                                            .map(i -> "{\"message\":{\"role\":\"assistant\",\"content\":\"x\"},\"done\":false}\n")
                                    : Flux.just("{\"message\":{\"role\":\"assistant\",\"content\":\"Hi\"},\"done\":false}\n",
                                            "{\"message\":{\"role\":\"assistant\",\"content\":\"\"},\"done\":true,"
                                                    + "\"done_reason\":\"stop\",\"prompt_eval_count\":7,\"eval_count\":3}\n");
                            return res.header("Content-Type", "application/x-ndjson").sendString(lines).then();
                        }
                        return res.header("Content-Type", "application/json").sendString(Mono.just("""
                                {"model":"m","message":{"role":"assistant","content":"Hi"},"done":true,
                                 "done_reason":"stop","prompt_eval_count":12,"eval_count":4}""")).then();
                    }))
                    .post("/groq/chat/completions", (req, res) -> req.receive().then(groqStatus == 200
                            ? res.header("Content-Type", "application/json").sendString(Mono.just("""
                                    {"id":"c","object":"chat.completion","created":1,"model":"openai/gpt-oss-20b",
                                     "choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
                                     "usage":{"prompt_tokens":1000,"completion_tokens":2000,"total_tokens":3000}}""")).then()
                            : res.status(groqStatus).header("Content-Type", "application/json")
                                    .sendString(Mono.just("{\"error\":{\"message\":\"slow down\"}}")).then())))
            .bindNow();

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        String base = "http://localhost:" + fake.port();
        registry.add("llmgate.providers.ollama.base-url", () -> base + "/ollama");
        registry.add("llmgate.cache.enabled", () -> "false"); // CacheIntegrationTest covers the cache
        registry.add("llmgate.providers.groq.base-url", () -> base + "/groq");
        registry.add("llmgate.providers.groq.api-key", () -> "k");
        registry.add("llmgate.providers.gemini.api-key", () -> ""); // gemini off: tests the "no key" path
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
    @Autowired
    MeterRegistry meters;

    WebTestClient client;

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToServer().baseUrl("http://localhost:" + port).responseTimeout(Duration.ofSeconds(20)).build();
        groqStatus = 200;
    }

    /** Sends a request and returns the request_log row it produced. */
    Map<String, Object> rowFor(String requestedModel) {
        return await().atMost(Duration.ofSeconds(10)).until(() -> db
                .sql("SELECT * FROM request_log WHERE requested_model = :m")
                .bind("m", requestedModel)
                .fetch().all().collectList().block(), rows -> !rows.isEmpty()).get(0);
    }

    /** By id: for catalog models, which other test classes sharing this database also use. */
    Map<String, Object> rowById(String id) {
        return await().atMost(Duration.ofSeconds(10)).until(() -> db
                .sql("SELECT * FROM request_log WHERE id = :id")
                .bind("id", UUID.fromString(id))
                .fetch().all().collectList().block(), rows -> !rows.isEmpty()).get(0);
    }

    long rowCount(String requestedModel) {
        return db.sql("SELECT count(*) AS n FROM request_log WHERE requested_model = :m").bind("m", requestedModel)
                .map(r -> r.get("n", Long.class)).one().block();
    }

    double counter(String name, String... tags) {
        var c = meters.find(name).tags(tags).counter();
        return c == null ? 0 : c.count();
    }

    @Test
    void successfulRequestIsLoggedWithTokensCostAndLatency() {
        double before = counter("llmgate.requests", "model", "gpt-oss-20b", "outcome", "success");

        String id = client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"gpt-oss-20b\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange().expectStatus().isOk()
                .returnResult(String.class).getResponseHeaders().getFirst("X-LLMGate-Request-Id");

        Map<String, Object> row = rowById(id);
        assertThat(row).containsEntry("provider", "groq").containsEntry("model_id", "gpt-oss-20b")
                .containsEntry("upstream_model", "openai/gpt-oss-20b").containsEntry("outcome", "success")
                .containsEntry("http_status", 200).containsEntry("prompt_tokens", 1000)
                .containsEntry("completion_tokens", 2000).containsEntry("finish_reason", "stop")
                .containsEntry("stream", false).containsEntry("cache", "none");
        assertThat(row.get("cost_usd").toString()).isEqualTo("0.00067500");
        assertThat((Long) row.get("latency_ms")).isGreaterThanOrEqualTo(0);
        assertThat(row.get("ttft_ms")).isNull();

        assertThat(counter("llmgate.requests", "model", "gpt-oss-20b", "outcome", "success")).isEqualTo(before + 1);
        assertThat(counter("llmgate.cost", "model", "gpt-oss-20b")).isGreaterThan(0);
        assertThat(counter("llmgate.tokens", "model", "gpt-oss-20b", "type", "completion")).isGreaterThanOrEqualTo(2000);
        assertThat(meters.find("llmgate.request.latency").tags("model", "gpt-oss-20b").timer().count()).isPositive();
    }

    @Test
    void providerErrorIsLoggedWithStatusAndCode() {
        groqStatus = 429;
        String model = "groq/err-" + UUID.randomUUID();
        client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"" + model + "\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange().expectStatus().isEqualTo(429);

        Map<String, Object> row = rowFor(model);
        assertThat(row).containsEntry("outcome", "error").containsEntry("http_status", 429)
                .containsEntry("error_code", "rate_limit_exceeded").containsEntry("provider", "groq");
        assertThat((String) row.get("error_message")).contains("slow down");
        assertThat(row.get("cost_usd")).isNull();
        // pass-through models share one metric label, so clients can't create unlimited series
        assertThat(counter("llmgate.requests", "model", "passthrough", "outcome", "error", "status", "429")).isPositive();
    }

    @Test
    void failuresBeforeRoutingAreLoggedToo() {
        String unknown = "nope-" + UUID.randomUUID();
        client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"" + unknown + "\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange().expectStatus().isNotFound();
        assertThat(rowFor(unknown)).containsEntry("provider", "gateway").containsEntry("http_status", 404)
                .containsEntry("error_code", "model_not_found").containsEntry("model_id", null);

        String noKey = "gemini/nokey-" + UUID.randomUUID(); // unique: other test classes call gemini too
        client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"" + noKey + "\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange().expectStatus().isEqualTo(503);
        assertThat(rowFor(noKey)).containsEntry("provider", "gemini").containsEntry("http_status", 503)
                .containsEntry("error_code", "provider_unavailable");
    }

    @Test
    void streamIsLoggedOnceWithTimeToFirstToken() {
        String model = "ollama/stream-" + UUID.randomUUID();
        client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"" + model + "\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange().expectStatus().isOk().expectBody(String.class).returnResult();

        Map<String, Object> row = rowFor(model);
        assertThat(row).containsEntry("stream", true).containsEntry("outcome", "success")
                .containsEntry("prompt_tokens", 7).containsEntry("completion_tokens", 3)
                .containsEntry("finish_reason", "stop");
        assertThat(row.get("ttft_ms")).isNotNull();
        await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(2)).until(() -> rowCount(model) == 1);
    }

    @Test
    void clientDisconnectIsLoggedAs499() {
        String model = "ollama/slow-" + UUID.randomUUID();
        client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"" + model + "\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange().expectStatus().isOk()
                .returnResult(String.class).getResponseBody().take(2).blockLast(Duration.ofSeconds(10));

        Map<String, Object> row = rowFor(model);
        assertThat(row).containsEntry("outcome", "client_disconnect").containsEntry("http_status", 499);
        assertThat(row.get("ttft_ms")).isNotNull();
    }
}
