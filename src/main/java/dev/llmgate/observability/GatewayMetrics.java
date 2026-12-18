package dev.llmgate.observability;

import java.time.Duration;

import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;

/**
 * Prometheus metrics, one update per finished request. Names as Prometheus shows them:
 * <pre>
 * llmgate_requests_total{provider,model,outcome,status,stream,cache,fallback,route}   (provider/model = who answered)
 * llmgate_request_latency_seconds_bucket{provider,model,outcome,stream,le}   (histogram → p50/p95/p99)
 * llmgate_ttft_seconds_bucket{provider,model,le}                             (streams: time to first token)
 * llmgate_tokens_total{provider,model,type=prompt|completion}
 * llmgate_cost_usd_total{provider,model}
 * llmgate_cache_saved_usd_total{model,layer}                                (what cache hits would have cost)
 * </pre>
 * An escalated "auto" request's whole cost, including the discarded first answer, counts for the model
 * that answered in the end.
 * Cache hits are recorded with provider="cache", so provider latency stays the providers' own.
 * The model label is the catalog id; any pass-through model is labelled "passthrough". Clients choose
 * the model string, so using it raw as a label would let them create unlimited time series
 * (a "cardinality explosion") and overload Prometheus.
 */
@Component
public class GatewayMetrics {

    private final MeterRegistry meters;

    public GatewayMetrics(MeterRegistry meters) {
        this.meters = meters;
    }

    public void record(RequestRecord r) {
        String model = r.modelId() == null ? "unknown" : r.catalogModel() ? r.modelId() : "passthrough";
        Tags base = Tags.of("provider", r.provider(), "model", model);

        Counter.builder("llmgate.requests")
                .description("Chat requests by result")
                .tags(base)
                .tag("outcome", r.outcome().label())
                .tag("status", Integer.toString(r.httpStatus()))
                .tag("stream", Boolean.toString(r.stream()))
                .tag("cache", r.cache())
                .tag("fallback", Boolean.toString(r.fallbackFrom() != null))
                .tag("route", r.auto() ? "auto" : "direct")
                .register(meters)
                .increment();

        Timer.builder("llmgate.request.latency")
                .description("Time from request to full answer (or failure)")
                .tags(base)
                .tag("outcome", r.outcome().label())
                .tag("stream", Boolean.toString(r.stream()))
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(5))
                .maximumExpectedValue(Duration.ofMinutes(2))
                .register(meters)
                .record(Duration.ofMillis(r.latencyMs()));

        if (r.ttftMs() != null) {
            Timer.builder("llmgate.ttft")
                    .description("Time to first streamed token")
                    .tags(base)
                    .publishPercentileHistogram()
                    .minimumExpectedValue(Duration.ofMillis(5))
                    .maximumExpectedValue(Duration.ofMinutes(1))
                    .register(meters)
                    .record(Duration.ofMillis(r.ttftMs()));
        }
        if (r.promptTokens() != null) {
            tokens(base, "prompt").increment(r.promptTokens());
        }
        if (r.completionTokens() != null) {
            tokens(base, "completion").increment(r.completionTokens());
        }
        if (r.costSavedUsd() != null) {
            Counter.builder("llmgate.cache.saved").baseUnit("usd")
                    .description("List-price cost of model calls that cache hits avoided")
                    .tag("model", model).tag("layer", r.cache().substring("hit-".length()))
                    .register(meters).increment(r.costSavedUsd().doubleValue());
        }
        if (r.costUsd() != null) {
            Counter.builder("llmgate.cost").baseUnit("usd").description("List-price cost of answered requests")
                    .tags(base).register(meters).increment(r.costUsd().doubleValue());
        }
    }

    private Counter tokens(Tags base, String type) {
        return Counter.builder("llmgate.tokens").description("Tokens processed").tags(base).tag("type", type).register(meters);
    }
}
