package dev.llmgate.observability;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** The single place a finished request is reported: metrics, the request_log table, and one log line. */
@Component
public class RequestObserver {

    private static final Logger log = LoggerFactory.getLogger(RequestObserver.class);

    private final GatewayMetrics metrics;
    private final RequestLogWriter writer;

    public RequestObserver(GatewayMetrics metrics, RequestLogWriter writer) {
        this.metrics = metrics;
        this.writer = writer;
    }

    public void record(RequestRecord r) {
        try {
            metrics.record(r);
            writer.offer(r);
            log.info("request id={} model={} provider={} stream={} outcome={} status={} latency_ms={} ttft_ms={} tokens={}/{} cost_usd={} cache={}{}{}",
                    r.id(), r.modelId() == null ? r.requestedModel() : r.modelId(), r.provider(), r.stream(),
                    r.outcome().label(), r.httpStatus(), r.latencyMs(), r.ttftMs(), r.promptTokens(),
                    r.completionTokens(), r.costUsd(),
                    r.cacheSimilarity() == null ? r.cache() : r.cache() + String.format(java.util.Locale.ROOT, "(%.3f)", r.cacheSimilarity()),
                    r.errorCode() == null ? "" : " error=" + r.errorCode(),
                    r.attempts() > 1 ? " attempts=[" + r.attemptDetail() + "]" : "");
        } catch (RuntimeException e) {
            // Observability must never break the request it is observing.
            log.warn("Could not record request {}: {}", r.id(), e.toString());
        }
    }
}
