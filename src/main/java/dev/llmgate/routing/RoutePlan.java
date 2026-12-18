package dev.llmgate.routing;

import java.util.List;

/**
 * How one request will be served.
 *
 * @param name   what the client asked for, resolved: "auto" or a model id. Cached answers are keyed by it.
 * @param ladder models that count as what was asked for, cheapest first. For a named model, just that one.
 * @param chain  every model to try, in order: the ladder, then fallbacks for outages
 */
public record RoutePlan(String name, List<ModelRoute> ladder, List<ModelRoute> chain) {

    /** True if an unusable answer from this model should be thrown away and the next rung asked instead. */
    public boolean canEscalateFrom(ModelRoute route) {
        int i = ladder.indexOf(route);
        return i >= 0 && i < ladder.size() - 1;
    }

    public boolean inLadder(String modelId) {
        return ladder.stream().anyMatch(r -> r.modelId().equals(modelId));
    }
}
