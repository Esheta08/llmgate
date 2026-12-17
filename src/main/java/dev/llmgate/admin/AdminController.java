package dev.llmgate.admin;

import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import dev.llmgate.cache.ResponseCache;
import dev.llmgate.chaos.ChaosState;
import dev.llmgate.chaos.Fault;
import dev.llmgate.resilience.CircuitBreakers;

/**
 * Operator endpoints. NOTE: unauthenticated until Phase 7 adds admin keys; don't expose port 8080 publicly.
 * <pre>
 * GET    /admin/circuits                 breaker state per deployment
 * POST   /admin/circuits/reset           close every breaker and forget its history
 * GET    /admin/chaos                    injected faults (404 unless llmgate.chaos.enabled=true)
 * PUT    /admin/chaos/{provider}         e.g. {"errorRate":1.0,"status":503}
 * DELETE /admin/chaos/{provider} | /admin/chaos
 * </pre>
 */
@RestController
@RequestMapping(path = "/admin", produces = MediaType.APPLICATION_JSON_VALUE)
public class AdminController {

    private final CircuitBreakers breakers;
    private final ChaosState chaos;
    private final ResponseCache cache;

    public AdminController(CircuitBreakers breakers, ChaosState chaos, ResponseCache cache) {
        this.breakers = breakers;
        this.chaos = chaos;
        this.cache = cache;
    }

    /** Entries currently stored in each layer (-1 = that store is unreachable). */
    @GetMapping("/cache")
    public reactor.core.publisher.Mono<Map<String, Long>> cacheSizes() {
        return cache.sizes().map(n -> Map.of("exact", n[0], "semantic", n[1]));
    }

    /** Empties both layers, e.g. after changing a system prompt's meaning or an embedding model. */
    @DeleteMapping("/cache")
    public reactor.core.publisher.Mono<Map<String, Long>> clearCache() {
        return cache.clear().map(n -> Map.of("exactDeleted", n[0], "semanticDeleted", n[1]));
    }

    @GetMapping("/circuits")
    public List<CircuitBreakers.Status> circuits() {
        return breakers.statuses();
    }

    @PostMapping("/circuits/reset")
    public List<CircuitBreakers.Status> resetCircuits() {
        breakers.resetAll();
        return breakers.statuses();
    }

    @GetMapping("/chaos")
    public Map<String, Fault> faults() {
        requireChaos();
        return chaos.all();
    }

    @PutMapping(path = "/chaos/{provider}", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, Fault> inject(@PathVariable String provider, @RequestBody Fault fault) {
        requireChaos();
        chaos.set(provider, fault);
        return chaos.all();
    }

    @DeleteMapping("/chaos/{provider}")
    public Map<String, Fault> clear(@PathVariable String provider) {
        requireChaos();
        chaos.clear(provider);
        return chaos.all();
    }

    @DeleteMapping("/chaos")
    public Map<String, Fault> clearAll() {
        requireChaos();
        chaos.clearAll();
        return chaos.all();
    }

    /** Pretend the endpoint doesn't exist unless chaos was switched on at startup. */
    private void requireChaos() {
        if (!chaos.enabled()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }
}
