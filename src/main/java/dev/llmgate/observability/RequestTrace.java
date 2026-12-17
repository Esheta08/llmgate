package dev.llmgate.observability;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.Usage;
import dev.llmgate.provider.ProviderException;
import dev.llmgate.resilience.Attempt;
import dev.llmgate.routing.ModelRoute;

/**
 * Collects facts about one request while it runs (route, first token, usage...) and turns them into a
 * {@link RequestRecord} exactly once, however the request ends. A single request's signals arrive in
 * order, so only the "finished" flag needs to be atomic.
 */
public final class RequestTrace {

    private static final int MAX_ERROR_MESSAGE = 1000;

    private final UUID id = UUID.randomUUID();
    private final Instant createdAt = Instant.now();
    private final long startNanos = System.nanoTime();
    private final String requestedModel;
    private final boolean stream;

    private ModelRoute route;
    private ModelRoute primary;
    private final List<Attempt> attempts = new CopyOnWriteArrayList<>();
    private Usage usage;
    private Double costUsd;
    private String finishReason;
    private Long ttftMs;
    private final java.util.concurrent.atomic.AtomicBoolean finished = new java.util.concurrent.atomic.AtomicBoolean();
    /** Set when a failure names a provider before any route was chosen (e.g. "groq has no API key"). */
    private String failedProvider;

    public RequestTrace(ChatCompletionRequest request) {
        this.requestedModel = request.model();
        this.stream = request.isStream();
    }

    public void route(ModelRoute route) {
        this.route = route;
    }

    /** The model the client asked for (first in the fallback chain). */
    public void primary(ModelRoute primary) {
        this.primary = primary;
    }

    /** The failover executor appends every call here as it happens. */
    public List<Attempt> attempts() {
        return attempts;
    }

    /** The asked-for model, if a different one answered; else null. */
    public String fallbackFrom() {
        return route != null && primary != null && !route.modelId().equals(primary.modelId()) ? primary.modelId() : null;
    }

    public void usage(Usage usage, Double costUsd) {
        this.usage = usage;
        this.costUsd = costUsd;
    }

    public void finishReason(String finishReason) {
        if (finishReason != null) {
            this.finishReason = finishReason;
        }
    }

    /** Call on every visible token; only the first one counts. */
    public void firstToken() {
        if (ttftMs == null) {
            ttftMs = elapsedMs();
        }
    }

    public long elapsedMs() {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    public Long ttftMs() {
        return ttftMs;
    }

    public UUID id() {
        return id;
    }

    public RequestRecord success() {
        return build(RequestRecord.Outcome.SUCCESS, 200, null, null);
    }

    /** Failed before any response was sent: the client got an HTTP error. */
    public RequestRecord failure(Throwable e) {
        if (e instanceof ProviderException p) {
            failedProvider = p.provider();
            return build(RequestRecord.Outcome.ERROR, p.status().value(), p.openAiCode(), p.getMessage());
        }
        return build(RequestRecord.Outcome.ERROR, 500, "internal_error", String.valueOf(e));
    }

    /** Failed after the 200 and some tokens went out. */
    public RequestRecord streamFailure(Throwable e) {
        String code = e instanceof ProviderException p ? p.openAiCode() : "stream_error";
        return build(RequestRecord.Outcome.STREAM_ERROR, 200, code, e.getMessage());
    }

    public RequestRecord clientDisconnect() {
        return build(RequestRecord.Outcome.CLIENT_DISCONNECT, 499, null, null); // 499: nginx's "client closed request"
    }

    /** True the first time only, so a request can never be recorded twice. */
    public boolean markFinished() {
        // Atomic: a client cancel can race with completion on another thread.
        return finished.compareAndSet(false, true);
    }

    private RequestRecord build(RequestRecord.Outcome outcome, int status, String errorCode, String errorMessage) {
        if (errorMessage != null && errorMessage.length() > MAX_ERROR_MESSAGE) {
            errorMessage = errorMessage.substring(0, MAX_ERROR_MESSAGE) + "...";
        }
        // When everything failed there is no serving route: describe the last model tried.
        ModelRoute shown = route != null ? route : attempts.isEmpty() ? null : attempts.get(attempts.size() - 1).route();
        return new RequestRecord(
                id,
                createdAt,
                null,
                requestedModel,
                shown == null ? null : shown.modelId(),
                shown != null && shown.pricing() != null && shown.pricing().id().equals(shown.modelId()),
                shown != null ? shown.provider().name() : failedProvider != null ? failedProvider : "gateway",
                shown == null ? null : shown.upstreamModel(),
                stream,
                outcome,
                status,
                errorCode,
                errorMessage,
                finishReason,
                usage == null ? null : usage.promptTokens(),
                usage == null ? null : usage.completionTokens(),
                costUsd == null ? null : BigDecimal.valueOf(costUsd),
                elapsedMs(),
                ttftMs,
                "none",
                Math.max(1, attempts.size()),
                fallbackFrom(),
                attempts.isEmpty() ? null : attempts.stream().map(Attempt::describe).collect(Collectors.joining(", ")));
    }
}
