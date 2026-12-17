package dev.llmgate.cache;

import reactor.core.publisher.Mono;

/** Turns text into a vector whose direction captures its meaning. */
public interface Embedder {

    /** Stored with each vector: vectors from different models can't be compared. */
    String model();

    Mono<float[]> embed(String text);
}
