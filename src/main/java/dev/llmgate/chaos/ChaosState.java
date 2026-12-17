package dev.llmgate.chaos;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Which faults are switched on, per provider. Changed at runtime through /admin/chaos. */
@Component
public class ChaosState {

    private final boolean enabled;
    private final Map<String, Fault> faults = new ConcurrentHashMap<>();

    public ChaosState(@Value("${llmgate.chaos.enabled:false}") boolean enabled) {
        this.enabled = enabled;
    }

    public boolean enabled() {
        return enabled;
    }

    public Fault get(String provider) {
        return faults.get(provider);
    }

    public Map<String, Fault> all() {
        return Map.copyOf(faults);
    }

    public void set(String provider, Fault fault) {
        faults.put(provider, fault);
    }

    public void clear(String provider) {
        faults.remove(provider);
    }

    public void clearAll() {
        faults.clear();
    }
}
