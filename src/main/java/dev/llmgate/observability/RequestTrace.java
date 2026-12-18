package dev.llmgate.observability;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.Usage;
import dev.llmgate.cache.CachedAnswer;
import dev.llmgate.provider.ProviderException;
import dev.llmgate.resilience.Attempt;
import dev.llmgate.access.AccessException;
import dev.llmgate.access.ApiKey;
import dev.llmgate.access.Limits;
import dev.llmgate.access.Reservation;
import dev.llmgate.routing.ModelRoute;
import dev.llmgate.routing.RoutePlan;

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
    private String cache = "none";
    private Double cacheSimilarity;
    /** Set on a cache hit: the request was answered without calling any model. */
    private CachedAnswer cachedAnswer;
    private RoutePlan plan;
    /** "auto": the model whose empty answer was thrown away, and what that cost. */
    private String escalatedFrom;
    private double discardedUsd;
    private int discardedPrompt;
    private int discardedCompletion;
    private ApiKey apiKey;
    private Reservation reservation;
    private Limits limits = Limits.NONE;
    private long outputChars;

    public RequestTrace(ChatCompletionRequest request, ApiKey apiKey) {
        this.apiKey = apiKey;
        this.requestedModel = request.model();
        this.stream = request.isStream();
    }

    public void limits(Limits limits) {
        this.limits = limits;
    }

    public Limits limits() {
        return limits;
    }

    /** Set once tokens and budget were reserved for a model call; must be settled when the request ends. */
    public void reservation(Reservation reservation) {
        this.reservation = reservation;
        this.limits = reservation.limits();
    }

    public Reservation reservation() {
        return reservation;
    }

    /** Length of streamed text so far: the basis for an estimate if the stream ends before the usage arrives. */
    public void output(int chars) {
        outputChars += chars;
    }

    /**
     * Tokens of the last model call: the provider's own count or, when the request was cut short before that
     * arrived, an estimate. Null for a failed call. Without the estimate, hanging up early would be free.
     */
    public Usage billableUsage(RequestRecord.Outcome outcome) {
        if (usage != null || outcome == RequestRecord.Outcome.ERROR || reservation == null) {
            return usage;
        }
        int answer = (int) (outputChars / 4);
        return new Usage(reservation.promptTokens(), answer, reservation.promptTokens() + answer);
    }

    /** The model that answered or, if none had started to, the one asked first. */
    public ModelRoute billableRoute() {
        return route != null ? route : primary;
    }

    public int discardedTokens() {
        return discardedPrompt + discardedCompletion;
    }

    public double discardedUsd() {
        return discardedUsd;
    }

    public void route(ModelRoute route) {
        this.route = route;
    }

    public void plan(RoutePlan plan) {
        this.plan = plan;
        this.primary = plan.chain().get(0);
    }

    /** An answer that was paid for but thrown away: its cost and tokens are added to the final ones. */
    public void escalated(ModelRoute from, Usage discarded, Double costUsd) {
        this.escalatedFrom = from.modelId();
        if (discarded != null) {
            discardedPrompt += discarded.promptTokens();
            discardedCompletion += discarded.completionTokens();
        }
        discardedUsd += costUsd == null ? 0 : costUsd;
    }

    /** The model "auto" started on, if a stronger one had to take over because its answer was empty. */
    public String escalatedFrom() {
        return escalatedFrom;
    }

    /** The failover executor appends every call here as it happens. */
    public List<Attempt> attempts() {
        return attempts;
    }

    /**
     * The asked-for model, if a different one answered; else null. Stepping up the "auto" ladder because of an
     * empty answer is the router working as intended, not a fallback; moving on because of an outage is one.
     */
    public String fallbackFrom() {
        if (escalatedFrom != null && route != null && plan.inLadder(route.modelId())) {
            return null;
        }
        return route != null && primary != null && !route.modelId().equals(primary.modelId()) ? primary.modelId() : null;
    }

    /** @return the request's total cost, including any discarded answer */
    public Double usage(Usage usage, Double costUsd) {
        this.usage = usage;
        this.costUsd = costUsd == null ? (discardedUsd > 0 ? (Double) discardedUsd : null) : (Double) (costUsd + discardedUsd);
        return this.costUsd;
    }

    /** What the cache did: none, miss, refresh, hit-exact, hit-semantic. */
    public void cache(String status, Double similarity) {
        this.cache = status;
        this.cacheSimilarity = similarity;
    }

    /** Answered from the cache: free, no attempts, and the saving is what the original call cost. */
    public void cacheHit(CachedAnswer answer) {
        this.cachedAnswer = answer;
        this.finishReason = answer.finishReason();
        this.costUsd = 0.0;
    }

    public String cache() {
        return cache;
    }

    public Double cacheSimilarity() {
        return cacheSimilarity;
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
            if (p instanceof AccessException) {
                return build(RequestRecord.Outcome.REJECTED, p.status().value(), p.openAiCode(), p.getMessage());
            }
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
        if (cachedAnswer != null) {
            CachedAnswer a = cachedAnswer;
            return new RequestRecord(id, createdAt, apiKey == null ? null : apiKey.id(), requestedModel, a.modelId(), isCatalog(primary),
                    "cache", a.upstreamModel(), stream, outcome, status, errorCode, errorMessage, finishReason,
                    null, null, BigDecimal.ZERO, elapsedMs(), ttftMs, cache, 0, null, null, cacheSimilarity,
                    a.costUsd() == null ? null : BigDecimal.valueOf(a.costUsd()), null);
        }
        // When everything failed there is no serving route: describe the last model tried.
        ModelRoute shown = route != null ? route : attempts.isEmpty() ? null : attempts.get(attempts.size() - 1).route();
        return new RequestRecord(
                id,
                createdAt,
                apiKey == null ? null : apiKey.id(),
                requestedModel,
                shown == null ? null : shown.modelId(),
                isCatalog(shown),
                shown != null ? shown.provider().name() : failedProvider != null ? failedProvider : "gateway",
                shown == null ? null : shown.upstreamModel(),
                stream,
                outcome,
                status,
                errorCode,
                errorMessage,
                finishReason,
                total(usage == null ? null : usage.promptTokens(), discardedPrompt),
                total(usage == null ? null : usage.completionTokens(), discardedCompletion),
                // costUsd is unset if the stronger model then failed: the discarded answer was still billed
                costUsd != null ? BigDecimal.valueOf(costUsd) : discardedUsd > 0 ? BigDecimal.valueOf(discardedUsd) : null,
                elapsedMs(),
                ttftMs,
                cache,
                Math.max(1, attempts.size()),
                fallbackFrom(),
                attempts.isEmpty() ? null : attempts.stream().map(Attempt::describe).collect(Collectors.joining(", ")),
                cacheSimilarity,
                null,
                escalatedFrom);
    }

    private static Integer total(Integer last, int discarded) {
        return last == null ? (discarded > 0 ? (Integer) discarded : null) : (Integer) (last + discarded);
    }

    private static boolean isCatalog(ModelRoute r) {
        return r != null && r.pricing() != null && r.pricing().id().equals(r.modelId());
    }
}
