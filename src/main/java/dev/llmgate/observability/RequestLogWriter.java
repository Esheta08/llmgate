package dev.llmgate.observability;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.stereotype.Component;

import dev.llmgate.config.GatewayProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Result;
import io.r2dbc.spi.Statement;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Writes request rows to Postgres without slowing requests down.
 * <ul>
 * <li>{@link #offer} only puts the row in a bounded in-memory queue: O(1), never blocks, never fails the request.</li>
 * <li>A background loop drains the queue every flush interval and inserts rows in multi-row batches,
 * so 1,000 requests/s is about 5 inserts/s, not 1,000.</li>
 * <li>If Postgres is down or slow, the queue fills and new rows are dropped and counted
 * ({@code llmgate_request_log_dropped_total}). Losing some log rows is better than failing user traffic.</li>
 * </ul>
 * Trade-off: rows still in the queue are lost if the process is killed hard. A clean shutdown flushes them.
 */
@Component
public class RequestLogWriter implements InitializingBean, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(RequestLogWriter.class);

    private static final String INSERT = """
            INSERT INTO request_log (id, created_at, api_key_id, requested_model, model_id, provider, upstream_model,
                stream, outcome, http_status, error_code, error_message, finish_reason, prompt_tokens,
                completion_tokens, cost_usd, latency_ms, ttft_ms, cache, attempts, fallback_from, attempt_detail,
                cache_similarity, cost_saved_usd, escalated_from)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22,
                $23, $24, $25)
            """;

    private final ConnectionFactory connections;
    private final GatewayProperties.RequestLog config;
    private final BlockingQueue<RequestRecord> queue;
    private final Counter written;
    private final Counter dropped;
    private final Counter failedBatches;
    private Disposable loop;

    public RequestLogWriter(ConnectionFactory connections, GatewayProperties props, MeterRegistry meters) {
        this.connections = connections;
        this.config = props.requestLog();
        this.queue = new ArrayBlockingQueue<>(config.queueCapacity());
        this.written = Counter.builder("llmgate.request.log.written").description("Rows written to request_log").register(meters);
        this.dropped = Counter.builder("llmgate.request.log.dropped")
                .description("Rows dropped because the queue was full or the insert failed").register(meters);
        this.failedBatches = Counter.builder("llmgate.request.log.failed.batches").register(meters);
        Gauge.builder("llmgate.request.log.queue.size", queue, BlockingQueue::size).register(meters);
    }

    /** Never blocks, never throws. Returns false if the row was dropped. */
    public boolean offer(RequestRecord record) {
        boolean accepted = queue.offer(record);
        if (!accepted) {
            dropped.increment();
        }
        return accepted;
    }

    @Override
    public void afterPropertiesSet() {
        loop = Flux.interval(config.flushInterval())
                .onBackpressureDrop() // if a flush takes longer than the interval, skip ticks instead of piling up
                .concatMap(tick -> flush(), 1)
                .subscribe();
    }

    /** Writes everything queued right now, one batch at a time. */
    public Mono<Long> flush() {
        return Flux.defer(() -> {
            List<List<RequestRecord>> batches = new ArrayList<>();
            List<RequestRecord> batch = new ArrayList<>(config.batchSize());
            while (queue.drainTo(batch, config.batchSize()) > 0) {
                batches.add(batch);
                batch = new ArrayList<>(config.batchSize());
            }
            return Flux.fromIterable(batches);
        }).concatMap(this::insert).reduce(0L, Long::sum);
    }

    private Mono<Long> insert(List<RequestRecord> batch) {
        return Mono.usingWhen(
                Mono.from(connections.create()),
                conn -> Flux.from(bindAll(conn, batch).execute()).flatMap(Result::getRowsUpdated).reduce(0L, Long::sum),
                Connection::close)
                .doOnNext(written::increment)
                .onErrorResume(e -> {
                    failedBatches.increment();
                    dropped.increment(batch.size());
                    log.warn("Could not write {} request_log rows: {}", batch.size(), e.toString());
                    return Mono.just(0L);
                });
    }

    private static Statement bindAll(Connection conn, List<RequestRecord> batch) {
        Statement st = conn.createStatement(INSERT);
        for (int i = 0; i < batch.size(); i++) {
            if (i > 0) {
                st.add(); // one statement, many rows: the driver sends them in a single round trip
            }
            RequestRecord r = batch.get(i);
            bind(st, 0, r.id(), java.util.UUID.class);
            bind(st, 1, r.createdAt(), java.time.Instant.class);
            bind(st, 2, r.apiKeyId(), String.class);
            bind(st, 3, r.requestedModel(), String.class);
            bind(st, 4, r.modelId(), String.class);
            bind(st, 5, r.provider(), String.class);
            bind(st, 6, r.upstreamModel(), String.class);
            bind(st, 7, r.stream(), Boolean.class);
            bind(st, 8, r.outcome().label(), String.class);
            bind(st, 9, r.httpStatus(), Integer.class);
            bind(st, 10, r.errorCode(), String.class);
            bind(st, 11, r.errorMessage(), String.class);
            bind(st, 12, r.finishReason(), String.class);
            bind(st, 13, r.promptTokens(), Integer.class);
            bind(st, 14, r.completionTokens(), Integer.class);
            bind(st, 15, r.costUsd(), java.math.BigDecimal.class);
            bind(st, 16, r.latencyMs(), Long.class);
            bind(st, 17, r.ttftMs(), Long.class);
            bind(st, 18, r.cache(), String.class);
            bind(st, 19, r.attempts(), Integer.class);
            bind(st, 20, r.fallbackFrom(), String.class);
            bind(st, 21, r.attemptDetail(), String.class);
            bind(st, 22, r.cacheSimilarity() == null ? null : r.cacheSimilarity().floatValue(), Float.class);
            bind(st, 23, r.costSavedUsd(), java.math.BigDecimal.class);
            bind(st, 24, r.escalatedFrom(), String.class);
        }
        return st;
    }

    private static void bind(Statement st, int index, Object value, Class<?> type) {
        if (value == null) {
            st.bindNull(index, type);
        } else {
            st.bind(index, value);
        }
    }

    /** On a clean shutdown, stop the loop and write what's left (bounded wait). */
    @Override
    public void destroy() {
        if (loop != null) {
            loop.dispose();
        }
        try {
            Long n = flush().block(Duration.ofSeconds(5));
            log.info("Flushed {} request_log rows on shutdown", n);
        } catch (RuntimeException e) {
            log.warn("Could not flush request_log on shutdown: {}", e.toString());
        }
    }
}
