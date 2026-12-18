package dev.llmgate.provider.openai;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatMessage;
import dev.llmgate.config.GatewayProperties;
import reactor.core.publisher.Flux;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import static org.assertj.core.api.Assertions.assertThat;

class OpenAiStreamConnectionTest {

    static final String CHUNK = "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\","
            + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n";

    final Set<String> connections = ConcurrentHashMap.newKeySet();
    DisposableServer server;

    OpenAiCompatibleAdapter adapter(Flux<String> body) {
        server = HttpServer.create().port(0).doOnConnection(c -> connections.add(c.channel().id().asLongText()))
                .route(r -> r.post("/chat/completions", (req, res) ->
                        res.header("Content-Type", "text/event-stream").sse().sendString(body))).bindNow();
        return new OpenAiCompatibleAdapter("fake", new GatewayProperties.Provider("http://localhost:" + server.port(), "k", Duration.ofSeconds(10)));
    }

    @AfterEach
    void stop() {
        server.disposeNow();
    }

    static List<ChatCompletionChunk> stream(OpenAiCompatibleAdapter a) {
        return a.stream(new ChatCompletionRequest("m", List.of(new ChatMessage("user", "x")), null, null, null, true, null), "m")
                .flatMapMany(f -> f).collectList().block(Duration.ofSeconds(8));
    }

    @Test
    void streamsReuseOneConnection() throws InterruptedException {
        // The end of the response arrives a little after [DONE], as over a real network.
        OpenAiCompatibleAdapter a = adapter(Flux.concat(Flux.just(CHUNK, CHUNK, "data: [DONE]\n\n"),
                Flux.<String>empty().delaySubscription(Duration.ofMillis(30))));
        for (int i = 0; i < 5; i++) {
            assertThat(stream(a)).hasSize(2);
            Thread.sleep(20);
        }
        assertThat(connections).hasSize(1);
    }

    @Test
    void aProviderThatNeverClosesDoesNotHoldUpTheAnswer() {
        OpenAiCompatibleAdapter a = adapter(Flux.concat(Flux.just(CHUNK, "data: [DONE]\n\n"), Flux.never()));
        long start = System.nanoTime();
        assertThat(stream(a)).hasSize(1);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(3));
    }
}
