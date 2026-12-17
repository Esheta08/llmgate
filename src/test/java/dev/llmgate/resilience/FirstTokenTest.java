package dev.llmgate.resilience;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.Usage;
import dev.llmgate.provider.ChunkFactory;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class FirstTokenTest {

    final ChunkFactory f = new ChunkFactory("m");
    final AtomicInteger subscriptions = new AtomicInteger();

    Flux<ChatCompletionChunk> provider(Flux<ChatCompletionChunk> chunks) {
        return chunks.doOnSubscribe(s -> subscriptions.incrementAndGet());
    }

    @Test
    void waitsForFirstTokenThenReplaysItWithoutCallingTheProviderAgain() {
        Flux<ChatCompletionChunk> stream = FirstToken.await(provider(Flux.just(
                f.role(), f.content("Hel"), f.content("lo"), f.finish("stop"), f.usage(Usage.of(1, 2))))).block();

        List<ChatCompletionChunk> out = stream.collectList().block();
        assertThat(out).hasSize(5);
        assertThat(out.get(0).choices().get(0).delta().role()).isEqualTo("assistant");
        assertThat(out.get(1).choices().get(0).delta().content()).isEqualTo("Hel");
        assertThat(out.get(4).usage()).isNotNull();
        assertThat(out).extracting(ChatCompletionChunk::id).containsOnly(out.get(1).id());
        assertThat(subscriptions).hasValue(1);
    }

    @Test
    void errorBeforeFirstTokenFailsTheMonoSoTheExecutorCanFailOver() {
        StepVerifier.create(FirstToken.await(Flux.concat(Flux.just(f.role()), Flux.error(new IllegalStateException("overloaded")))))
                .expectErrorMessage("overloaded")
                .verify();
    }

    @Test
    void hiddenReasoningIsNotATokenButLaterErrorsAfterTextAreStillDelivered() {
        ChatCompletionChunk reasoningOnly = new ChatCompletionChunk("x", "chat.completion.chunk", 1, "m",
                List.of(new ChatCompletionChunk.Choice(0, new ChatCompletionChunk.Delta(null, null), null)), null);
        StepVerifier.create(FirstToken.await(Flux.just(f.role(), reasoningOnly).concatWith(Flux.error(new RuntimeException("down")))))
                .expectErrorMessage("down")
                .verify();

        Flux<ChatCompletionChunk> committed = FirstToken.await(
                Flux.just(f.content("Hi")).concatWith(Flux.error(new RuntimeException("mid-stream")))).block();
        StepVerifier.create(committed)
                .expectNextCount(2) // role + "Hi"
                .expectErrorMessage("mid-stream")
                .verify();
    }

    @Test
    void emptyStreamGivesEmptyFlux() {
        StepVerifier.create(FirstToken.await(Flux.just(f.role())).flatMapMany(s -> s)).verifyComplete();
    }
}
