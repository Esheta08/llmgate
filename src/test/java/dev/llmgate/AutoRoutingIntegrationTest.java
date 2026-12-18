package dev.llmgate;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

import dev.llmgate.resilience.CircuitBreakers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.awaitility.Awaitility.await;

/** Model "auto": gpt-oss-20b first, gpt-oss-120b when the first answer is empty. Both are one fake Groq here. */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class AutoRoutingIntegrationTest {

    static final String SMALL = "openai/gpt-oss-20b";
    static final String BIG = "openai/gpt-oss-120b";
    /** Per upstream model: ok | empty (all budget spent on reasoning) | cut (some text, then the limit) | down. */
    static final Map<String, String> behaviour = new ConcurrentHashMap<>();
    static final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>(
            Map.of(SMALL, new AtomicInteger(), BIG, new AtomicInteger()));

    static final DisposableServer fake = HttpServer.create().port(0)
            .route(r -> r.post("/groq/chat/completions", (req, res) -> req.receive().aggregate().asString().flatMap(body -> {
                String model = body.contains(BIG) ? BIG : SMALL;
                calls.get(model).incrementAndGet();
                String mode = behaviour.getOrDefault(model, "ok");
                if (mode.equals("down")) {
                    return res.status(503).header("Content-Type", "application/json")
                            .sendString(Mono.just("{\"error\":{\"message\":\"down\"}}")).then();
                }
                String text = mode.equals("empty") ? "" : "from " + model;
                String finish = mode.equals("ok") ? "stop" : "length";
                String usage = "\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":1000,\"total_tokens\":1100}";
                if (body.contains("\"stream\":true")) {
                    String head = "{\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"" + model + "\",\"choices\":[";
                    Flux<String> events = Flux.just(
                            head + "{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}",
                            head + "{\"index\":0,\"delta\":{\"reasoning\":\"hmm\"},\"finish_reason\":null}]}");
                    if (!text.isEmpty()) {
                        events = events.concatWithValues(head + "{\"index\":0,\"delta\":{\"content\":\"" + text + "\"},\"finish_reason\":null}]}");
                    }
                    events = events.concatWithValues(head + "{\"index\":0,\"delta\":{},\"finish_reason\":\"" + finish + "\"}]}",
                            head + "]," + usage + "}", "[DONE]");
                    return res.header("Content-Type", "text/event-stream").sendString(events.map(d -> "data: " + d + "\n\n")).then();
                }
                return res.header("Content-Type", "application/json").sendString(Mono.just(
                        "{\"id\":\"c\",\"object\":\"chat.completion\",\"created\":1,\"model\":\"" + model + "\",\"choices\":[{\"index\":0,"
                                + "\"message\":{\"role\":\"assistant\",\"content\":\"" + text + "\"},\"finish_reason\":\"" + finish + "\"}],"
                                + usage + "}")).then();
            })))
            .bindNow();

    // 100 prompt + 1000 completion tokens at each model's list price
    static final double SMALL_COST = 100 * 0.075e-6 + 1000 * 0.30e-6;
    static final double BIG_COST = 100 * 0.15e-6 + 1000 * 0.60e-6;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        String base = "http://localhost:" + fake.port();
        registry.add("llmgate.providers.ollama.base-url", () -> base + "/ollama");
        registry.add("llmgate.providers.groq.base-url", () -> base + "/groq");
        registry.add("llmgate.providers.groq.api-key", () -> "k");
        registry.add("llmgate.providers.gemini.api-key", () -> "");
        registry.add("llmgate.resilience.retry.initial-backoff", () -> "10ms");
        registry.add("llmgate.cache.semantic.enabled", () -> "false");
        registry.add("llmgate.request-log.flush-interval", () -> "100ms");
    }

    @AfterAll
    static void stop() {
        fake.disposeNow();
    }

    @Value("${local.server.port}")
    int port;
    @Autowired
    DatabaseClient db;
    @Autowired
    CircuitBreakers breakers;
    WebTestClient web;
    String prompt;

    @BeforeEach
    void reset(TestInfo info) {
        behaviour.clear();
        calls.values().forEach(c -> c.set(0));
        breakers.resetAll();
        prompt = info.getTestMethod().orElseThrow().getName();
        web = WebTestClient.bindToServer().baseUrl("http://localhost:" + port).responseTimeout(Duration.ofSeconds(20)).build();
    }

    @Test
    void aGoodCheapAnswerIsUsedAsIs() {
        HttpHeaders h = ask("auto").getResponseHeaders();
        assertThat(h.getFirst("X-LLMGate-Model")).isEqualTo("gpt-oss-20b");
        assertThat(h.getFirst("X-LLMGate-Escalated-From")).isNull();
        assertThat(calls.get(BIG).get()).isZero();
    }

    @Test
    void anEmptyAnswerEscalatesAndBothCallsAreCounted() {
        behaviour.put(SMALL, "empty");
        var r = ask("auto");
        HttpHeaders h = r.getResponseHeaders();
        assertThat(r.getResponseBody()).contains("from " + BIG);
        assertThat(h.getFirst("X-LLMGate-Model")).isEqualTo("gpt-oss-120b");
        assertThat(h.getFirst("X-LLMGate-Escalated-From")).isEqualTo("gpt-oss-20b");
        assertThat(h.getFirst("X-LLMGate-Fallback-From")).isNull(); // not an outage
        assertThat(Double.parseDouble(h.getFirst("X-LLMGate-Cost-USD"))).isCloseTo(SMALL_COST + BIG_COST, within(1e-8));
        assertThat(calls.get(SMALL).get()).isEqualTo(1); // an empty answer is not retried on the same model

        Map<String, Object> row = logRow(h.getFirst("X-LLMGate-Request-Id"));
        assertThat(row.get("requested_model")).isEqualTo("auto");
        assertThat(row.get("escalated_from")).isEqualTo("gpt-oss-20b");
        assertThat(row.get("fallback_from")).isNull();
        assertThat(row.get("completion_tokens")).isEqualTo(2000);
        assertThat((String) row.get("attempt_detail")).contains("gpt-oss-20b:error(empty_answer").contains("gpt-oss-120b:success");
    }

    @Test
    void aStreamEscalatesBeforeTheClientSeesAnything() {
        behaviour.put(SMALL, "empty");
        var r = web.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("model", "auto", "stream", true, "messages", List.of(Map.of("role", "user", "content", prompt))))
                .exchange().expectStatus().isOk().expectBody(String.class).returnResult();
        assertThat(r.getResponseHeaders().getFirst("X-LLMGate-Escalated-From")).isEqualTo("gpt-oss-20b");
        assertThat(r.getResponseBody()).contains("from " + BIG).contains("\"finish_reason\":\"stop\"").contains("[DONE]")
                .doesNotContain(SMALL).doesNotContain("\"finish_reason\":\"length\"");
        Map<String, Object> row = logRow(r.getResponseHeaders().getFirst("X-LLMGate-Request-Id"));
        assertThat(((Number) row.get("cost_usd")).doubleValue()).isCloseTo(SMALL_COST + BIG_COST, within(1e-8));
    }

    @Test
    void emptyAnswersDoNotOpenTheCircuit() {
        behaviour.put(SMALL, "empty");
        for (int i = 0; i < 8; i++) { // breaker default: opens at 50% failures once there are 5 calls
            prompt = prompt + i;
            ask("auto");
        }
        assertThat(calls.get(SMALL).get()).isEqualTo(8);
    }

    @Test
    void aPartlyWrittenAnswerIsKept() {
        behaviour.put(SMALL, "cut");
        var r = ask("auto");
        assertThat(r.getResponseBody()).contains("from " + SMALL).contains("\"length\"");
        assertThat(calls.get(BIG).get()).isZero();
    }

    @Test
    void whenTheTopRungIsEmptyTooTheClientGetsThatAnswerNotAnError() {
        behaviour.put(SMALL, "empty");
        behaviour.put(BIG, "empty");
        var r = ask("auto");
        assertThat(r.getResponseHeaders().getFirst("X-LLMGate-Model")).isEqualTo("gpt-oss-120b");
        assertThat(r.getResponseBody()).contains("\"finish_reason\":\"length\"");
    }

    @Test
    void theDiscardedAnswerIsStillBilledWhenTheStrongerModelFails() {
        behaviour.put(SMALL, "empty");
        behaviour.put(BIG, "down");
        var r = web.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON).header("X-LLMGate-Fallback", "off")
                .bodyValue(Map.of("model", "auto", "messages", List.of(Map.of("role", "user", "content", prompt))))
                .exchange().expectStatus().is5xxServerError().expectBody().returnResult();
        assertThat(r.getStatus().value()).isGreaterThanOrEqualTo(500);
        Map<String, Object> row = await().atMost(Duration.ofSeconds(5)).until(
                () -> db.sql("SELECT * FROM request_log WHERE escalated_from IS NOT NULL AND outcome = 'error'").fetch().first().block(),
                x -> x != null);
        assertThat(((Number) row.get("cost_usd")).doubleValue()).isCloseTo(SMALL_COST, within(1e-8));
        assertThat(row.get("completion_tokens")).isEqualTo(1000);
    }

    @Test
    void aNamedModelIsNeverSwitchedForAnEmptyAnswer() {
        behaviour.put(SMALL, "empty");
        var r = ask("gpt-oss-20b");
        assertThat(r.getResponseHeaders().getFirst("X-LLMGate-Model")).isEqualTo("gpt-oss-20b");
        assertThat(r.getResponseBody()).contains("\"finish_reason\":\"length\"");
        assertThat(calls.get(BIG).get()).isZero();
    }

    @Test
    void anOutageOfTheCheapModelIsAFallbackNotAnEscalation() {
        behaviour.put(SMALL, "down");
        HttpHeaders h = ask("auto").getResponseHeaders();
        assertThat(h.getFirst("X-LLMGate-Model")).isEqualTo("gpt-oss-120b");
        assertThat(h.getFirst("X-LLMGate-Fallback-From")).isEqualTo("gpt-oss-20b");
        assertThat(h.getFirst("X-LLMGate-Escalated-From")).isNull();
    }

    @Test
    void escalatedAnswersAreCachedUnderAutoOnly() {
        behaviour.put(SMALL, "empty");
        ask("auto");
        // The cache is filled in the background: ask again until it answers.
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(ask("auto").getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("hit-exact"));
        HttpHeaders hit = ask("auto").getResponseHeaders();
        assertThat(hit.getFirst("X-LLMGate-Model")).isEqualTo("gpt-oss-120b");
        // A hit saves both calls.
        assertThat(Double.parseDouble(hit.getFirst("X-LLMGate-Cost-Saved-USD"))).isCloseTo(SMALL_COST + BIG_COST, within(1e-8));
        assertThat(ask("gpt-oss-120b").getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
    }

    EntityExchangeResult<String> ask(String model) {
        return web.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("model", model, "messages", List.of(Map.of("role", "user", "content", prompt))))
                .exchange().expectStatus().isOk().expectBody(String.class).returnResult();
    }

    Map<String, Object> logRow(String id) {
        return await().atMost(Duration.ofSeconds(5)).until(
                () -> db.sql("SELECT * FROM request_log WHERE id = $1::uuid").bind(0, id).fetch().first().block(), row -> row != null);
    }
}
