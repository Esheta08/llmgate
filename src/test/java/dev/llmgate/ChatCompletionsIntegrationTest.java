package dev.llmgate;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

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

import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.netty.http.server.HttpServerRequest;
import reactor.netty.http.server.HttpServerResponse;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the real gateway against one fake server that plays Ollama, Groq and Gemini
 * (under /ollama, /groq and /gemini), so the whole request path is tested with no network or keys.
 */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ChatCompletionsIntegrationTest {

    /** Last request body and auth header each fake provider received. */
    static final Map<String, String> lastBody = new ConcurrentHashMap<>();
    static final Map<String, String> lastAuth = new ConcurrentHashMap<>();
    /** HTTP status each fake provider answers with (200 unless a test changes it). */
    static final Map<String, Integer> status = new ConcurrentHashMap<>();

    static final DisposableServer fake = HttpServer.create().port(0)
            .route(r -> r
                    .post("/ollama/api/chat", (req, res) -> answer("ollama", req, res, req.requestHeaders().get("Authorization"), """
                            {"model":"llama3.2:1b","message":{"role":"assistant","content":"Hi from Ollama"},
                             "done":true,"done_reason":"stop","prompt_eval_count":12,"eval_count":4}"""))
                    .post("/groq/chat/completions", (req, res) -> answer("groq", req, res, req.requestHeaders().get("Authorization"), """
                            {"id":"chatcmpl-x","object":"chat.completion","created":1,"model":"openai/gpt-oss-20b",
                             "choices":[{"index":0,"message":{"role":"assistant","content":"Hi from Groq","reasoning":"hidden"},
                                         "logprobs":null,"finish_reason":"stop"}],
                             "usage":{"prompt_tokens":1000,"completion_tokens":2000,"total_tokens":3000,"queue_time":0.1},
                             "x_groq":{"id":"req_1"}}"""))
                    .route(req -> req.uri().startsWith("/gemini/models/"), (req, res) ->
                            answer("gemini", req, res, req.requestHeaders().get("x-goog-api-key"), """
                            {"candidates":[{"content":{"role":"model","parts":[
                                {"text":"thinking...","thought":true},{"text":"Hi from "},{"text":"Gemini"}]},
                              "finishReason":"MAX_TOKENS"}],
                             "usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":5,"thoughtsTokenCount":20},
                             "modelVersion":"gemini-3.5-flash-lite"}""")))
            .bindNow();

    static Mono<Void> answer(String provider, HttpServerRequest req, HttpServerResponse res, String auth, String ok) {
        return req.receive().aggregate().asString().defaultIfEmpty("").flatMap(body -> {
            lastBody.put(provider, req.uri() + " " + body);
            if (auth != null) {
                lastAuth.put(provider, auth);
            }
            int code = status.getOrDefault(provider, 200);
            String payload = code == 200 ? ok : "{\"error\":{\"message\":\"fake " + code + "\"}}";
            return res.status(code).header("Content-Type", "application/json").sendString(Mono.just(payload)).then();
        });
    }

    @DynamicPropertySource
    static void providerUrls(DynamicPropertyRegistry registry) {
        String base = "http://localhost:" + fake.port();
        registry.add("llmgate.providers.ollama.base-url", () -> base + "/ollama");
        registry.add("llmgate.cache.enabled", () -> "false"); // CacheIntegrationTest covers the cache
        registry.add("llmgate.providers.groq.base-url", () -> base + "/groq");
        registry.add("llmgate.providers.groq.api-key", () -> "test-groq-key");
        registry.add("llmgate.providers.gemini.base-url", () -> base + "/gemini");
        registry.add("llmgate.providers.gemini.api-key", () -> "test-gemini-key");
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
        client = WebTestClient.bindToServer().baseUrl("http://localhost:" + port).build();
        status.clear();
        lastBody.clear();
        lastAuth.clear();
    }

    private WebTestClient.ResponseSpec chat(String json) {
        return client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON).bodyValue(json).exchange();
    }

    /** Pinned to the asked-for model, to test how a provider's own error reaches the client. */
    private WebTestClient.ResponseSpec chatNoFallback(String json) {
        return client.post().uri("/v1/chat/completions").header("X-LLMGate-Fallback", "off")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(json).exchange();
    }

    @Test
    void ollamaRequestIsTranslatedAndPricedAtZero() {
        chat("""
                {"model":"llama3.2:1b","temperature":0.2,"max_tokens":50,"user":"ignored-field",
                 "messages":[{"role":"system","content":"Be brief."},{"role":"user","content":"Hello"}]}""")
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-LLMGate-Provider", "ollama")
                .expectHeader().valueEquals("X-LLMGate-Cost-USD", "0.00000000")
                .expectHeader().exists("X-LLMGate-Latency-Ms")
                .expectBody()
                .jsonPath("$.object").isEqualTo("chat.completion")
                .jsonPath("$.choices[0].message.content").isEqualTo("Hi from Ollama")
                .jsonPath("$.usage.total_tokens").isEqualTo(16);
        assertThat(lastBody.get("ollama")).contains("\"num_predict\":50").contains("\"stream\":false");
    }

    @Test
    void groqGetsUpstreamModelIdAndBearerKeyAndCostIsComputed() {
        chat("{\"model\":\"gpt-oss-20b\",\"messages\":[{\"role\":\"user\",\"content\":\"Hi\"}]}")
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-LLMGate-Provider", "groq")
                .expectHeader().valueEquals("X-LLMGate-Model", "gpt-oss-20b")
                // 1000 in * $0.075/M + 2000 out * $0.30/M = $0.000675
                .expectHeader().valueEquals("X-LLMGate-Cost-USD", "0.00067500")
                .expectBody()
                .jsonPath("$.choices[0].message.content").isEqualTo("Hi from Groq")
                .jsonPath("$.choices[0].message.reasoning").doesNotExist()
                .jsonPath("$.x_groq").doesNotExist();
        assertThat(lastBody.get("groq")).contains("\"model\":\"openai/gpt-oss-20b\"").contains("\"stream\":false");
        assertThat(lastAuth.get("groq")).isEqualTo("Bearer test-groq-key");
    }

    @Test
    void geminiResponseDropsThoughtsAndMapsFinishReasonAndUsage() {
        chat("""
                {"model":"gemini-flash-lite","max_tokens":25,
                 "messages":[{"role":"system","content":"Be brief."},{"role":"user","content":"Hello"}]}""")
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-LLMGate-Provider", "gemini")
                .expectBody()
                .jsonPath("$.model").isEqualTo("gemini-3.5-flash-lite")
                .jsonPath("$.choices[0].message.content").isEqualTo("Hi from Gemini")
                .jsonPath("$.choices[0].finish_reason").isEqualTo("length")
                .jsonPath("$.usage.prompt_tokens").isEqualTo(10)
                .jsonPath("$.usage.completion_tokens").isEqualTo(25);
        assertThat(lastBody.get("gemini"))
                .startsWith("/gemini/models/gemini-flash-lite-latest:generateContent")
                .contains("\"systemInstruction\"").contains("\"maxOutputTokens\":25");
        assertThat(lastAuth.get("gemini")).isEqualTo("test-gemini-key");
    }

    @Test
    void providerSlashModelPassesThroughWithoutKnownCost() {
        chat("{\"model\":\"ollama/llama3.2:3b\",\"messages\":[{\"role\":\"user\",\"content\":\"Hi\"}]}")
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-LLMGate-Provider", "ollama")
                .expectHeader().doesNotExist("X-LLMGate-Cost-USD");
        assertThat(lastBody.get("ollama")).contains("\"model\":\"llama3.2:3b\"");
    }

    @Test
    void usesDefaultModelWhenNoneGiven() {
        chat("{\"messages\":[{\"role\":\"user\",\"content\":\"Hi\"}]}")
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-LLMGate-Model", "llama3.2:1b");
    }

    @Test
    void unknownCatalogModelIs404WithoutCallingAnyProvider() {
        chat("{\"model\":\"gpt-9\",\"messages\":[{\"role\":\"user\",\"content\":\"Hi\"}]}")
                .expectStatus().isNotFound()
                .expectBody().jsonPath("$.error.code").isEqualTo("model_not_found");
        assertThat(lastBody).isEmpty();
    }

    @Test
    void providerRateLimitBecomes429RateLimitError() {
        status.put("groq", 429);
        chatNoFallback("{\"model\":\"gpt-oss-20b\",\"messages\":[{\"role\":\"user\",\"content\":\"Hi\"}]}")
                .expectStatus().isEqualTo(429)
                .expectHeader().valueEquals("X-LLMGate-Provider", "groq")
                .expectBody().jsonPath("$.error.type").isEqualTo("rate_limit_error");
    }

    @Test
    void providerOutageBecomes502() {
        status.put("gemini", 503);
        chatNoFallback("{\"model\":\"gemini-flash\",\"messages\":[{\"role\":\"user\",\"content\":\"Hi\"}]}")
                .expectStatus().isEqualTo(502)
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("provider_error")
                .jsonPath("$.error.message").value(m -> assertThat((String) m).contains("gemini returned 503")
                        .doesNotContain("test-gemini-key"));
    }

    @Test
    void rejectsEmptyMessagesInOpenAiErrorFormat() {
        chat("{\"model\":\"x\",\"messages\":[]}")
                .expectStatus().isBadRequest()
                .expectBody().jsonPath("$.error.type").isEqualTo("invalid_request_error");
    }

    @Test
    void listsCatalogModels() {
        client.get().uri("/v1/models").exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.object").isEqualTo("list")
                .jsonPath("$.data.length()").isEqualTo(6) // 5 catalog models + "auto"
                .jsonPath("$.data[0].id").isEqualTo("auto")
                .jsonPath("$.data[?(@.id=='gemini-flash')].owned_by").isEqualTo("gemini");
    }
}
