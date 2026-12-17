package dev.llmgate.provider;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatCompletionResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Translates between the gateway's OpenAI-shaped requests and one provider's own API.
 * The rest of the gateway only ever sees OpenAI-shaped objects.
 */
public interface ProviderAdapter {

    /** Short id used in config, logs, metrics and routing, e.g. "groq". */
    String name();

    /** False when the provider needs an API key and none was set; the gateway then won't route to it. */
    boolean isConfigured();

    /**
     * Sends one non-streaming chat request.
     *
     * @param upstreamModel the provider's own model id, already resolved from the catalog
     */
    Mono<ChatCompletionResponse> complete(ChatCompletionRequest request, String upstreamModel);

    /**
     * Starts a streaming chat request. Two stages on purpose:
     * <ul>
     * <li>the Mono succeeds once the provider has accepted the request (HTTP 2xx). If it fails
     * (bad model, rate limit, outage), nothing has been sent to the client yet, so the gateway can
     * still answer with a normal HTTP error, or in Phase 4, quietly try another provider.</li>
     * <li>the Flux then emits OpenAI-shaped chunks. Adapters should end it with a chunk that carries
     * {@code usage}, so the gateway can price the request.</li>
     * </ul>
     */
    Mono<Flux<ChatCompletionChunk>> stream(ChatCompletionRequest request, String upstreamModel);
}
