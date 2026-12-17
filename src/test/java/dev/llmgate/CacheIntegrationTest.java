package dev.llmgate;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The response cache against real Redis and pgvector. Providers and the embedding model are fakes: each
 * test decides which vector a prompt gets, so similarity is exact and the threshold is tested precisely.
 * Model under test: gpt-oss-20b (fake Groq, priced, so savings are non-zero); its fallback here is
 * llama3.2:1b (fake Ollama), because Gemini has no key in this test.
 */
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CacheIntegrationTest {

    static final int DIMS = 768;
    /** Prompt → vector. Prompts not listed get their own axis, so they match nothing else. */
    static final Map<String, float[]> vectors = new ConcurrentHashMap<>();
    static final Map<String, Integer> axes = new ConcurrentHashMap<>();
    static final AtomicInteger groqCalls = new AtomicInteger();
    static final AtomicInteger ollamaCalls = new AtomicInteger();
    static volatile int groqStatus = 200;
    static volatile boolean embedFails = false;

    /** A unit vector at the given cosine similarity to axis 0 (in the plane of axes 0 and 1). */
    static float[] atSimilarity(double cos) {
        float[] v = new float[DIMS];
        v[0] = (float) cos;
        v[1] = (float) Math.sqrt(1 - cos * cos);
        return v;
    }

    static float[] vectorFor(String prompt) {
        float[] v = vectors.get(prompt);
        if (v != null) {
            return v;
        }
        float[] own = new float[DIMS];
        own[2 + axes.computeIfAbsent(prompt, p -> axes.size()) % (DIMS - 2)] = 1;
        return own;
    }

    static final DisposableServer fake = HttpServer.create().port(0)
            .route(r -> r
                    .post("/groq/chat/completions", (req, res) -> req.receive().aggregate().asString().flatMap(body -> {
                        int n = groqCalls.incrementAndGet();
                        if (groqStatus != 200) {
                            return res.status(groqStatus).header("Content-Type", "application/json")
                                    .sendString(Mono.just("{\"error\":{\"message\":\"down\"}}")).then();
                        }
                        String finish = body.contains("TRUNCATE") ? "length" : "stop";
                        String answer = "groq answer " + n;
                        String head = "{\"id\":\"c" + n + "\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"openai/gpt-oss-20b\",";
                        if (body.contains("\"stream\":true")) {
                            return res.header("Content-Type", "text/event-stream").sendString(Flux.just(
                                    head + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}",
                                    head + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"groq \"},\"finish_reason\":null}]}",
                                    head + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer " + n + "\"},\"finish_reason\":null}]}",
                                    head + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"" + finish + "\"}]}",
                                    head + "\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":200,\"total_tokens\":300}}",
                                    "[DONE]").map(d -> "data: " + d + "\n\n")).then();
                        }
                        return res.header("Content-Type", "application/json").sendString(Mono.just(
                                "{\"id\":\"c" + n + "\",\"object\":\"chat.completion\",\"created\":1,\"model\":\"openai/gpt-oss-20b\","
                                        + "\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"" + answer
                                        + "\"},\"finish_reason\":\"" + finish + "\"}],"
                                        + "\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":200,\"total_tokens\":300}}")).then();
                    }))
                    .post("/ollama/api/chat", (req, res) -> req.receive().aggregate().asString().flatMap(body -> {
                        ollamaCalls.incrementAndGet();
                        return res.header("Content-Type", "application/json").sendString(Mono.just("""
                                {"model":"llama3.2:1b","message":{"role":"assistant","content":"ollama answer"},"done":true,
                                 "done_reason":"stop","prompt_eval_count":12,"eval_count":4}""")).then();
                    }))
                    .post("/ollama/api/embed", (req, res) -> req.receive().aggregate().asString().flatMap(body -> {
                        if (embedFails) {
                            return res.status(500).sendString(Mono.just("{\"error\":\"embedding model crashed\"}")).then();
                        }
                        // The gateway sends {"model":..,"input":"search_query: <prompt>",..}; recover the prompt.
                        String input = body.replaceAll("(?s).*\"input\":\"search_query: ((?:[^\"\\\\]|\\\\.)*)\".*", "$1")
                                .replace("\\\"", "\"").replace("\\'", "'");
                        float[] v = vectorFor(input);
                        String arr = IntStream.range(0, v.length).mapToObj(i -> Float.toString(v[i]))
                                .collect(Collectors.joining(",", "[", "]"));
                        return res.header("Content-Type", "application/json")
                                .sendString(Mono.just("{\"model\":\"nomic-embed-text\",\"embeddings\":[" + arr + "]}")).then();
                    })))
            .bindNow();

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        String base = "http://localhost:" + fake.port();
        registry.add("llmgate.providers.ollama.base-url", () -> base + "/ollama");
        registry.add("llmgate.providers.groq.base-url", () -> base + "/groq");
        registry.add("llmgate.providers.groq.api-key", () -> "k");
        registry.add("llmgate.providers.gemini.api-key", () -> ""); // chain: gpt-oss-20b → llama3.2:1b
        registry.add("llmgate.resilience.retry.initial-backoff", () -> "10ms");
        registry.add("llmgate.cache.semantic.threshold", () -> "0.92");
        registry.add("llmgate.request-log.flush-interval", () -> "100ms");
    }

    @AfterAll
    static void stop() {
        fake.disposeNow();
    }

    @org.springframework.beans.factory.annotation.Value("${local.server.port}")
    int port;
    WebTestClient web;
    @Autowired
    DatabaseClient db;
    @Autowired
    MeterRegistry meters;

    /** Unique per test, so entries left by one test never answer another's prompts. */
    String tag;

    @BeforeEach
    void reset(TestInfo info) {
        tag = info.getTestMethod().orElseThrow().getName();
        groqStatus = 200;
        embedFails = false;
        web = WebTestClient.bindToServer().baseUrl("http://localhost:" + port).responseTimeout(Duration.ofSeconds(20)).build();
    }

    // ---------- exact layer ----------

    @Test
    void identicalRequestIsServedFromRedisWithoutCallingTheModel() {
        String prompt = "Explain idempotency " + tag;
        var first = chat(prompt, null);
        assertThat(first.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
        String firstAnswer = content(first);
        awaitStored("exact", 1);

        int callsBefore = groqCalls.get();
        var second = chat(prompt, null);
        HttpHeaders h = second.getResponseHeaders();
        assertThat(h.getFirst("X-LLMGate-Cache")).isEqualTo("hit-exact");
        assertThat(h.getFirst("X-LLMGate-Provider")).isEqualTo("cache");
        assertThat(h.getFirst("X-LLMGate-Model")).isEqualTo("gpt-oss-20b");
        assertThat(h.getFirst("X-LLMGate-Attempts")).isEqualTo("0");
        // 100 prompt tokens at $0.075/M + 200 completion tokens at $0.30/M
        assertThat(Double.parseDouble(h.getFirst("X-LLMGate-Cost-Saved-USD"))).isEqualTo(0.0000675, org.assertj.core.data.Offset.offset(1e-9));
        assertThat(h.getFirst("X-LLMGate-Cost-USD")).isEqualTo("0.00000000");
        assertThat(content(second)).isEqualTo(firstAnswer);
        assertThat(groqCalls.get()).isEqualTo(callsBefore);

        Map<String, Object> row = logRow(h.getFirst("X-LLMGate-Request-Id"));
        assertThat(row.get("cache")).isEqualTo("hit-exact");
        assertThat(row.get("provider")).isEqualTo("cache");
        assertThat(row.get("attempts")).isEqualTo(0);
        assertThat(((Number) row.get("cost_usd")).doubleValue()).isZero();
        assertThat(((Number) row.get("cost_saved_usd")).doubleValue()).isGreaterThan(0);
    }

    @Test
    void differentSettingsOrModelDoNotShareAnswers() {
        String prompt = "Name a prime number " + tag;
        chat(prompt, null);
        awaitStored("exact", 1);

        var hotter = web.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("model", "gpt-oss-20b", "temperature", 0.9,
                        "messages", List.of(Map.of("role", "user", "content", prompt))))
                .exchange().expectStatus().isOk().expectBody(Map.class).returnResult();
        assertThat(hotter.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");

        var otherModel = chat("llama3.2:1b", prompt, null);
        assertThat(otherModel.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
    }

    // ---------- semantic layer ----------

    @Test
    void paraphraseAboveThresholdGetsTheStoredAnswer() {
        String original = "What is a circuit breaker " + tag + "?";
        String paraphrase = "Explain the circuit breaker pattern " + tag + ".";
        vectors.put(original, atSimilarity(1.0));
        vectors.put(paraphrase, atSimilarity(0.95));

        String answer = content(chat(original, null));
        awaitStored("semantic", 1);

        int callsBefore = groqCalls.get();
        var hit = chat(paraphrase, null);
        HttpHeaders h = hit.getResponseHeaders();
        assertThat(h.getFirst("X-LLMGate-Cache")).isEqualTo("hit-semantic");
        assertThat(Double.parseDouble(h.getFirst("X-LLMGate-Cache-Similarity"))).isEqualTo(0.95, org.assertj.core.data.Offset.offset(0.001));
        assertThat(content(hit)).isEqualTo(answer);
        assertThat(groqCalls.get()).isEqualTo(callsBefore);

        // A semantic hit also fills the exact layer, so the same paraphrase next time takes the 1 ms path.
        awaitStored("exact", 2); // the original's entry + the paraphrase's
        assertThat(chat(paraphrase, null).getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("hit-exact");
        Map<String, Object> row = logRow(h.getFirst("X-LLMGate-Request-Id"));
        assertThat(((Number) row.get("cache_similarity")).doubleValue()).isEqualTo(0.95, org.assertj.core.data.Offset.offset(0.001));
    }

    @Test
    void similarButBelowThresholdCallsTheModel() {
        String original = "How do I undo the last git commit " + tag + "?";
        String lookalike = "How do I undo the last git push " + tag + "?";
        vectors.put(original, atSimilarity(1.0));
        vectors.put(lookalike, atSimilarity(0.90)); // like the real 0.918 pair: close, but a different answer

        chat(original, null);
        awaitStored("semantic", 1);
        int callsBefore = groqCalls.get();
        var miss = chat(lookalike, null);
        assertThat(miss.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
        // The best candidate's score is still reported: useful for tuning the threshold.
        assertThat(Double.parseDouble(miss.getResponseHeaders().getFirst("X-LLMGate-Cache-Similarity"))).isEqualTo(0.90, org.assertj.core.data.Offset.offset(0.001));
        assertThat(groqCalls.get()).isEqualTo(callsBefore + 1);
    }

    @Test
    void wordSwapIsRejectedEvenWhenVerySimilarButAParaphraseBehindItStillHits() {
        String commit = "How do I undo the last git commit " + tag + "?";
        String push = "How do I undo the last git push " + tag + "?";
        String paraphrase = "How can I undo my last git push " + tag + "?";
        vectors.put(commit, atSimilarity(0.97));   // nearest to the paraphrase, but a different question
        vectors.put(push, atSimilarity(0.93));
        vectors.put(paraphrase, atSimilarity(1.0));

        chat(commit, null);
        awaitStored("semantic", 1);
        double rejectedBefore = counter("llmgate.cache.rejected", "reason", "word_swap");
        // push vs stored commit: similar enough, but a word swap → miss, model called
        var miss = chat(push, null);
        assertThat(miss.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
        assertThat(counter("llmgate.cache.rejected", "reason", "word_swap")).isGreaterThan(rejectedBefore);
        String pushAnswer = content(miss);
        awaitStored("semantic", 2);

        // The paraphrase's nearest is "commit" (0.97, rejected: commit↔push swap); next is "push" (0.93): a hit.
        var hit = chat(paraphrase, null);
        assertThat(hit.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("hit-semantic");
        assertThat(content(hit)).isEqualTo(pushAnswer);
    }

    @Test
    void guardBlocksPromptsThatDifferOnlyInANumberOrName() {
        String ww1 = "What year did World War 1 start " + tag + "?";
        String ww2 = "What year did World War 2 start " + tag + "?";
        String french = "Translate 'good morning' into French " + tag;
        String spanish = "Translate 'good morning' into Spanish " + tag;
        // Nearly identical vectors: only the guard can tell them apart.
        vectors.put(ww1, atSimilarity(1.0));
        vectors.put(ww2, atSimilarity(0.99));
        vectors.put(french, atSimilarity(1.0));
        vectors.put(spanish, atSimilarity(0.99));

        chat(ww1, null);
        chat(french, null);
        awaitStored("semantic", 2); // both originals
        assertThat(chat(ww2, null).getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
        assertThat(chat(spanish, null).getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
    }

    @Test
    void multiTurnConversationsUseOnlyTheExactLayer() {
        List<Map<String, String>> convo = List.of(
                Map.of("role", "user", "content", "Tell me about Java " + tag),
                Map.of("role", "assistant", "content", "Java is a language."),
                Map.of("role", "user", "content", "And its garbage collector?"));
        double semanticBefore = counter("llmgate.cache.lookups", "layer", "semantic");
        var first = post(Map.of("model", "gpt-oss-20b", "messages", convo), null);
        assertThat(first.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
        awaitStored("exact", 1);
        var second = post(Map.of("model", "gpt-oss-20b", "messages", convo), null);
        assertThat(second.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("hit-exact");
        assertThat(counter("llmgate.cache.lookups", "layer", "semantic")).isEqualTo(semanticBefore);
    }

    // ---------- what is (not) stored ----------

    @Test
    void fallbackAnswersAreNotCachedAsTheRequestedModel() {
        String prompt = "Fallback question " + tag;
        groqStatus = 503;
        var viaFallback = chat(prompt, null);
        assertThat(viaFallback.getResponseHeaders().getFirst("X-LLMGate-Model")).isEqualTo("llama3.2:1b");

        groqStatus = 200;
        int callsBefore = groqCalls.get();
        var next = chat(prompt, null);
        assertThat(next.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
        assertThat(next.getResponseHeaders().getFirst("X-LLMGate-Model")).isEqualTo("gpt-oss-20b");
        assertThat(groqCalls.get()).isEqualTo(callsBefore + 1);
    }

    @Test
    void truncatedAnswersAreNotCached() {
        String prompt = "TRUNCATE this " + tag;
        chat(prompt, null);
        double storesBefore = counter("llmgate.cache.stores", "layer", "exact");
        int callsBefore = groqCalls.get();
        assertThat(chat(prompt, null).getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
        assertThat(groqCalls.get()).isEqualTo(callsBefore + 1);
        assertThat(counter("llmgate.cache.stores", "layer", "exact")).isEqualTo(storesBefore);
    }

    // ---------- streaming ----------

    @Test
    void streamedAnswersAreCachedAndCanBeReplayedAsJsonOrStream() {
        String prompt = "Stream me " + tag;
        String sse = stream(prompt).getResponseBody();
        assertThat(sse).contains("groq ").contains("[DONE]");
        awaitStored("exact", 1);

        int callsBefore = groqCalls.get();
        var json = chat(prompt, null);
        assertThat(json.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("hit-exact");
        assertThat(content(json)).startsWith("groq answer ");

        var replay = stream(prompt);
        assertThat(replay.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("hit-exact");
        assertThat(replay.getResponseHeaders().getFirst("X-LLMGate-Provider")).isEqualTo("cache");
        assertThat(replay.getResponseBody())
                .contains("\"role\":\"assistant\"")
                .contains(content(json))
                .contains("\"finish_reason\":\"stop\"")
                .contains("cache=hit-exact")
                .contains("[DONE]");
        assertThat(groqCalls.get()).isEqualTo(callsBefore);
    }

    // ---------- client control and failure handling ----------

    @Test
    void headerCanTurnTheCacheOffOrForceARefresh() {
        String prompt = "Header control " + tag;
        chat(prompt, null);
        awaitStored("exact", 1);

        var off = chat(prompt, "off");
        assertThat(off.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("none");

        double storesBefore = counter("llmgate.cache.stores", "layer", "exact");
        var refresh = chat(prompt, "refresh");
        assertThat(refresh.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("refresh");
        String fresh = content(refresh);
        await().atMost(Duration.ofSeconds(5)).until(() -> counter("llmgate.cache.stores", "layer", "exact") > storesBefore);
        assertThat(content(chat(prompt, null))).isEqualTo(fresh);
    }

    @Test
    void highTemperatureRequestsBypassTheCache() {
        var r = web.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("model", "gpt-oss-20b", "temperature", 1.5,
                        "messages", List.of(Map.of("role", "user", "content", "Write a wild poem " + tag))))
                .exchange().expectStatus().isOk().expectBody(Map.class).returnResult();
        assertThat(r.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("none");
    }

    @Test
    void aBrokenEmbeddingModelIsAMissNotAnError() {
        embedFails = true;
        var r = chat("Embedding down " + tag, null);
        assertThat(r.getResponseHeaders().getFirst("X-LLMGate-Cache")).isEqualTo("miss");
        assertThat(content(r)).startsWith("groq answer ");
    }

    // ---------- helpers ----------

    EntityExchangeResult<Map> chat(String prompt, String cacheHeader) {
        return chat("gpt-oss-20b", prompt, cacheHeader);
    }

    EntityExchangeResult<Map> chat(String model, String prompt, String cacheHeader) {
        return post(Map.of("model", model, "messages", List.of(Map.of("role", "user", "content", prompt))), cacheHeader);
    }

    EntityExchangeResult<Map> post(Map<String, Object> body, String cacheHeader) {
        return web.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .headers(h -> {
                    if (cacheHeader != null) {
                        h.set("X-LLMGate-Cache", cacheHeader);
                    }
                })
                .bodyValue(body)
                .exchange().expectStatus().isOk().expectBody(Map.class).returnResult();
    }

    EntityExchangeResult<String> stream(String prompt) {
        return web.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("model", "gpt-oss-20b", "stream", true,
                        "messages", List.of(Map.of("role", "user", "content", prompt))))
                .exchange().expectStatus().isOk().expectBody(String.class).returnResult();
    }

    @SuppressWarnings("unchecked")
    static String content(EntityExchangeResult<Map> r) {
        List<Map<String, Object>> choices = (List<Map<String, Object>>) r.getResponseBody().get("choices");
        return (String) ((Map<String, Object>) choices.get(0).get("message")).get("content");
    }

    double counter(String name, String tag, String value) {
        return meters.find(name).tag(tag, value).counters().stream().mapToDouble(Counter::count).sum();
    }

    /** Successful cache writes per layer when the test started. */
    final Map<String, Double> storesAtStart = new ConcurrentHashMap<>();

    double storesOk(String layer) {
        return meters.find("llmgate.cache.stores").tag("layer", layer).tag("result", "ok").counters()
                .stream().mapToDouble(Counter::count).sum();
    }

    @BeforeEach
    void snapshotStores() {
        for (String layer : List.of("exact", "semantic")) {
            storesAtStart.put(layer, storesOk(layer));
        }
    }

    /** Stores run in the background after the answer is sent: wait until this test has made {@code total} of them. */
    void awaitStored(String layer, int total) {
        await().atMost(Duration.ofSeconds(5)).until(() -> storesOk(layer) >= storesAtStart.get(layer) + total);
    }

    Map<String, Object> logRow(String id) {
        return await().atMost(Duration.ofSeconds(5)).until(
                () -> db.sql("SELECT * FROM request_log WHERE id = $1::uuid").bind(0, id).fetch().first().block(),
                row -> row != null);
    }
}
