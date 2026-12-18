package dev.llmgate.resilience;

import java.util.List;

import dev.llmgate.api.dto.ChatCompletionChunk;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Holds a stream back until its first real token, so a stream can still fail over.
 * <p>
 * Nothing is sent to the client until this Mono succeeds. If the provider fails before producing
 * any text (an error, an in-stream "overloaded" event, a connection drop), the Mono fails and the
 * {@link FailoverExecutor} can quietly try the next model. Once the first token has arrived, the
 * stream is committed to this provider: the client has seen text, and switching would garble it.
 * <p>
 * Role-only chunks and invisible chunks (e.g. hidden reasoning) don't count as tokens and are
 * dropped; a single role chunk is put back at the front, with the stream's own id.
 */
public final class FirstToken {

    private FirstToken() {
    }

    public static Mono<Flux<ChatCompletionChunk>> await(Flux<ChatCompletionChunk> chunks) {
        return await(chunks, null);
    }

    /**
     * @param rejectEmptyFrom a provider name to fail with {@link EmptyAnswerException} when the stream was cut
     *                        off before any text (all budget spent on hidden reasoning); null to pass it on
     */
    public static Mono<Flux<ChatCompletionChunk>> await(Flux<ChatCompletionChunk> chunks, String rejectEmptyFrom) {
        return chunks
                .filter(c -> c.hasContentOrFinish() || c.usage() != null)
                // switchOnFirst: look at the first signal, then hand on the rest of the SAME subscription
                // (no second request to the provider). cancelSourceOnComplete=false: the outer Flux below
                // completes right away, but the provider stream must keep going for whoever reads it next.
                .switchOnFirst((first, rest) -> {
                    if (first.hasError()) {
                        return Flux.<Flux<ChatCompletionChunk>>error(first.getThrowable());
                    }
                    if (!first.hasValue()) {
                        return Flux.just(Flux.<ChatCompletionChunk>empty()); // completed with no output at all
                    }
                    if (rejectEmptyFrom != null && first.get().isCutOffWithoutText()) {
                        // Read to the end first: the token counts, which are billed, come after the finish chunk.
                        return rest.mapNotNull(ChatCompletionChunk::usage).collectList()
                                .<Flux<ChatCompletionChunk>>flatMap(u -> Mono.error(new EmptyAnswerException(
                                        rejectEmptyFrom, u.isEmpty() ? null : u.get(u.size() - 1))))
                                .flux();
                    }
                    return Flux.just(Flux.concat(Mono.just(roleChunk(first.get())), rest));
                }, false)
                // single(), not next(): next() would cancel the source on its first item.
                .single();
    }

    private static ChatCompletionChunk roleChunk(ChatCompletionChunk like) {
        return new ChatCompletionChunk(like.id(), "chat.completion.chunk", like.created(), like.model(),
                List.of(new ChatCompletionChunk.Choice(0, new ChatCompletionChunk.Delta("assistant", ""), null)), null);
    }
}
