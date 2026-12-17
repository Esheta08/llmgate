package dev.llmgate;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.netty.http.server.HttpServerResponse;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Streaming against fake providers that stream in each provider's real wire format:
 * Ollama (NDJSON), Groq (OpenAI SSE) and Gemini (its own SSE).
 */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class StreamingIntegrationTest {

    static final JsonMapper JSON = JsonMapper.builder().build();
    static final Map<String, String> lastBody = new ConcurrentHashMap<>();
    static volatile int groqStatus = 200;

    /** For the disconnect test: how many lines the slow fake sent, and whether the gateway hung up on it. */
    static final AtomicInteger slowLinesSent = new AtomicInteger();
    static final AtomicBoolean slowCancelled = new AtomicBoolean();

    static final DisposableServer fake = HttpServer.create().port(0)
            .route(r -> r
                    .post("/ollama/api/chat", (req, res) -> req.receive().aggregate().asString().flatMap(body -> {
                        lastBody.put("ollama", body);
                        if (body.contains("\"model\":\"slow\"")) {
                            return ndjson(res, Flux.interval(Duration.ofMillis(50)).take(100)
                                    .map(i -> "{\"message\":{\"role\":\"assistant\",\"content\":\"t" + i + " \"},\"done\":false}\n")
                                    .doOnNext(l -> slowLinesSent.incrementAndGet())
                                    .doOnCancel(() -> slowCancelled.set(true)));
                        }
                        if (body.contains("\"model\":\"boom\"")) {
                            return ndjson(res, Flux.just(
                                    "{\"message\":{\"role\":\"assistant\",\"content\":\"Hel\"},\"done\":false}\n",
                                    "{\"error\":\"model runner crashed\"}\n"));
                        }
                        return ndjson(res, Flux.just(
                                "{\"model\":\"llama3.2:1b\",\"message\":{\"role\":\"assistant\",\"content\":\"Hel\"},\"done\":false}\n",
                                "{\"model\":\"llama3.2:1b\",\"message\":{\"role\":\"assistant\",\"content\":\"lo!\"},\"done\":false}\n",
                                "{\"model\":\"llama3.2:1b\",\"message\":{\"role\":\"assistant\",\"content\":\"\"},\"done\":true,"
                                        + "\"done_reason\":\"stop\",\"prompt_eval_count\":20,\"eval_count\":2}\n"));
                    }))
                    .post("/groq/chat/completions", (req, res) -> req.receive().aggregate().asString().flatMap(body -> {
                        lastBody.put("groq", body);
                        if (groqStatus != 200) {
                            return res.status(groqStatus).header("Content-Type", "application/json")
                                    .sendString(Mono.just("{\"error\":{\"message\":\"Rate limit reached\"}}")).then();
                        }
                        String head = "{\"id\":\"chatcmpl-g\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"openai/gpt-oss-20b\",";
                        return sse(res, Flux.just(
                                head + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}",
                                head + "\"choices\":[{\"index\":0,\"delta\":{\"reasoning\":\"thinking hard\"},\"finish_reason\":null}]}",
                                head + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi \"},\"finish_reason\":null}]}",
                                head + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"there\"},\"finish_reason\":null}]}",
                                head + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],"
                                        + "\"x_groq\":{\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":2000}}}",
                                head + "\"choices\":[],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":2000,\"total_tokens\":3000}}",
                                "[DONE]"));
                    }))
                    .route(req -> req.uri().startsWith("/gemini/models/"), (req, res) -> req.receive().aggregate().asString()
                            .defaultIfEmpty("").flatMap(body -> {
                                lastBody.put("gemini", req.uri() + " " + body);
                                return sse(res, Flux.just(
                                        "{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"plan\",\"thought\":true}]}}],"
                                                + "\"usageMetadata\":{\"promptTokenCount\":9,\"thoughtsTokenCount\":4}}",
                                        "{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"One, \"}]}}],"
                                                + "\"usageMetadata\":{\"promptTokenCount\":9,\"candidatesTokenCount\":2,\"thoughtsTokenCount\":4}}",
                                        "{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"two.\"}]},\"finishReason\":\"STOP\"}],"
                                                + "\"usageMetadata\":{\"promptTokenCount\":9,\"candidatesTokenCount\":4,\"thoughtsTokenCount\":4},"
                                                + "\"modelVersion\":\"gemini-3.5-flash-lite\"}"));
                            })))
            .bindNow();

    static Mono<Void> ndjson(HttpServerResponse res, Flux<String> lines) {
        return res.header("Content-Type", "application/x-ndjson").sendString(lines).then();
    }

    static Mono<Void> sse(HttpServerResponse res, Flux<String> data) {
        return res.header("Content-Type", "text/event-stream").sendString(data.map(d -> "data: " + d + "\n\n")).then();
    }

    @DynamicPropertySource
    static void providerUrls(DynamicPropertyRegistry registry) {
        String base = "http://localhost:" + fake.port();
        registry.add("llmgate.providers.ollama.base-url", () -> base + "/ollama");
        registry.add("llmgate.cache.enabled", () -> "false"); // CacheIntegrationTest covers the cache
        registry.add("llmgate.providers.groq.base-url", () -> base + "/groq");
        registry.add("llmgate.providers.groq.api-key", () -> "k");
        registry.add("llmgate.providers.gemini.base-url", () -> base + "/gemini");
        registry.add("llmgate.providers.gemini.api-key", () -> "k");
    }

    @AfterAll
    static void stopFake() {
        fake.disposeNow();
    }

    @Value("${local.server.port}")
    int port;

    WebTestClient client;

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToServer().baseUrl("http://localhost:" + port).responseTimeout(Duration.ofSeconds(20)).build();
        groqStatus = 200;
        lastBody.clear();
    }

    /** A parsed SSE response: the JSON of each data event, whether [DONE] came, and the comment lines. */
    record Stream(List<JsonNode> events, boolean done, List<String> comments, String raw) {

        String text() {
            StringBuilder sb = new StringBuilder();
            for (JsonNode e : events) {
                JsonNode choices = e.get("choices");
                if (choices != null && !choices.isEmpty() && choices.get(0).get("delta").has("content")) {
                    sb.append(choices.get(0).get("delta").get("content").asString());
                }
            }
            return sb.toString();
        }

        List<JsonNode> withChoices() {
            return events.stream().filter(e -> e.has("choices") && !e.get("choices").isEmpty()).toList();
        }
    }

    Stream stream(String requestJson) {
        String raw = client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON) // like the OpenAI SDKs: Accept json, even when streaming
                .bodyValue(requestJson)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
                .expectBody(String.class).returnResult().getResponseBody();
        List<JsonNode> events = new java.util.ArrayList<>();
        List<String> comments = new java.util.ArrayList<>();
        boolean done = false;
        for (String line : raw.split("\n")) {
            if (line.startsWith("data:")) {
                String data = line.substring(5).trim();
                if (data.equals("[DONE]")) {
                    done = true;
                } else {
                    events.add(JSON.readTree(data));
                }
            } else if (line.startsWith(":")) {
                comments.add(line.substring(1).trim());
            }
        }
        return new Stream(events, done, comments, raw);
    }

    @Test
    void ollamaNdjsonBecomesOpenAiChunks() {
        Stream s = stream("{\"model\":\"llama3.2:1b\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");

        assertThat(s.text()).isEqualTo("Hello!");
        assertThat(s.done()).isTrue();
        JsonNode first = s.events().get(0);
        assertThat(first.get("object").asString()).isEqualTo("chat.completion.chunk");
        assertThat(first.get("choices").get(0).get("delta").get("role").asString()).isEqualTo("assistant");
        JsonNode lastChoice = s.withChoices().get(s.withChoices().size() - 1).get("choices").get(0);
        assertThat(lastChoice.get("finish_reason").asString()).isEqualTo("stop");
        // every chunk of one stream shares an id
        assertThat(s.events()).extracting(e -> e.get("id").asString()).containsOnly(first.get("id").asString());
        // no usage chunk unless the client asked for one
        assertThat(s.events()).noneMatch(e -> e.has("usage"));
        assertThat(s.comments()).anySatisfy(c -> assertThat(c).contains("provider=ollama").contains("cost_usd=0.00000000"));
        assertThat(lastBody.get("ollama")).contains("\"stream\":true");
    }

    @Test
    void groqStreamDropsReasoningAndSendsOneUsageChunkWhenAsked() {
        Stream s = stream("""
                {"model":"gpt-oss-20b","stream":true,"stream_options":{"include_usage":true},
                 "messages":[{"role":"user","content":"hi"}]}""");

        assertThat(s.text()).isEqualTo("Hi there");
        assertThat(s.raw()).doesNotContain("thinking hard").doesNotContain("reasoning").doesNotContain("x_groq");
        List<JsonNode> usage = s.events().stream().filter(e -> e.has("usage")).toList();
        assertThat(usage).hasSize(1);
        assertThat(usage.get(0).get("choices")).isEmpty();
        assertThat(usage.get(0).get("usage").get("total_tokens").asInt()).isEqualTo(3000);
        assertThat(s.events().get(s.events().size() - 1)).isEqualTo(usage.get(0)); // usage chunk is last
        // 1000 * 0.075/M + 2000 * 0.30/M
        assertThat(s.comments()).anySatisfy(c -> assertThat(c).contains("cost_usd=0.00067500"));
        assertThat(lastBody.get("groq")).contains("\"stream\":true").contains("\"include_usage\":true")
                .contains("\"model\":\"openai/gpt-oss-20b\"");
    }

    @Test
    void geminiStreamHidesThoughtsAndUsesFinalUsage() {
        Stream s = stream("""
                {"model":"gemini-flash-lite","stream":true,"stream_options":{"include_usage":true},
                 "messages":[{"role":"user","content":"count"}]}""");

        assertThat(s.text()).isEqualTo("One, two.");
        assertThat(s.raw()).doesNotContain("plan");
        JsonNode usage = s.events().get(s.events().size() - 1).get("usage");
        assertThat(usage.get("prompt_tokens").asInt()).isEqualTo(9);
        assertThat(usage.get("completion_tokens").asInt()).isEqualTo(8); // 4 visible + 4 thinking
        assertThat(lastBody.get("gemini")).startsWith("/gemini/models/gemini-flash-lite-latest:streamGenerateContent?alt=sse");
        assertThat(s.done()).isTrue();
    }

    @Test
    void errorBeforeFirstTokenIsANormalHttpError() {
        groqStatus = 429;
        client.post().uri("/v1/chat/completions").header("X-LLMGate-Fallback", "off").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"gpt-oss-20b\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody().jsonPath("$.error.type").isEqualTo("rate_limit_error");
    }

    @Test
    void errorMidStreamBecomesAnErrorEventWithoutDone() {
        Stream s = stream("{\"model\":\"ollama/boom\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");

        assertThat(s.text()).isEqualTo("Hel"); // what the client already got stays
        JsonNode last = s.events().get(s.events().size() - 1);
        assertThat(last.get("error").get("message").asString()).contains("model runner crashed");
        assertThat(s.done()).isFalse();
    }

    @Test
    void clientDisconnectCancelsTheUpstreamCall() {
        slowLinesSent.set(0);
        slowCancelled.set(false);

        // Read the first 3 events, then hang up, like a user closing the tab.
        client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"ollama/slow\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isOk()
                .returnResult(String.class)
                .getResponseBody()
                .take(3)
                .blockLast(Duration.ofSeconds(10));

        // The gateway must stop reading from the provider, so it stops paying for tokens nobody will read.
        await().atMost(Duration.ofSeconds(5)).untilTrue(slowCancelled);
        assertThat(slowLinesSent.get()).isLessThan(100);
    }
}
