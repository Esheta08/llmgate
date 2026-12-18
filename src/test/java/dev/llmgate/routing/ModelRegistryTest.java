package dev.llmgate.routing;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import dev.llmgate.api.dto.ChatCompletionChunk;
import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatCompletionResponse;
import dev.llmgate.api.dto.Usage;
import dev.llmgate.config.GatewayProperties;
import dev.llmgate.config.GatewayProperties.ModelEntry;
import dev.llmgate.cost.CostCalculator;
import dev.llmgate.provider.ProviderAdapter;
import dev.llmgate.provider.ProviderException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ModelRegistryTest {

    record Stub(String name, boolean isConfigured) implements ProviderAdapter {
        @Override
        public Mono<ChatCompletionResponse> complete(ChatCompletionRequest request, String upstreamModel) {
            return Mono.empty();
        }

        @Override
        public Mono<Flux<ChatCompletionChunk>> stream(ChatCompletionRequest request, String upstreamModel) {
            return Mono.empty();
        }
    }

    static final ModelEntry FAST = new ModelEntry("fast", "groq", "openai/gpt-oss-20b", 0.1, 0.4, List.of("local"));
    static final ModelEntry LOCAL = new ModelEntry("local", "ollama", "llama3.2:1b", 0, 0, null);

    static GatewayProperties props(List<ModelEntry> models) {
        return new GatewayProperties("local", 88.0, Map.of(), models, null, null, null, null, null);
    }

    final ModelRegistry registry = new ModelRegistry(props(List.of(FAST, LOCAL)),
            List.of(new Stub("groq", true), new Stub("ollama", true), new Stub("gemini", false)));

    @Test
    void resolvesCatalogIdUpstreamIdDefaultAndPassThrough() {
        assertThat(registry.resolve("fast").upstreamModel()).isEqualTo("openai/gpt-oss-20b");
        assertThat(registry.resolve("openai/gpt-oss-20b").modelId()).isEqualTo("fast");
        assertThat(registry.resolve(null).modelId()).isEqualTo("local");
        assertThat(registry.resolve("  ").modelId()).isEqualTo("local");

        ModelRoute pass = registry.resolve("ollama/qwen3:4b");
        assertThat(pass.provider().name()).isEqualTo("ollama");
        assertThat(pass.upstreamModel()).isEqualTo("qwen3:4b");
        assertThat(pass.pricing()).isNull();

        // provider/model that is in the catalog keeps its price
        assertThat(registry.resolve("groq/openai/gpt-oss-20b").pricing()).isEqualTo(FAST);
    }

    static ModelRegistry withAuto(boolean groqUp, String... ladder) {
        ModelEntry big = new ModelEntry("big", "groq", "openai/gpt-oss-120b", 0.15, 0.6, null);
        return new ModelRegistry(new GatewayProperties("local", 88.0, Map.of(), List.of(FAST, big, LOCAL), null, null, null,
                new GatewayProperties.Routing(List.of(ladder)), null), List.of(new Stub("groq", groqUp), new Stub("ollama", true)));
    }

    static List<String> ids(List<ModelRoute> routes) {
        return routes.stream().map(ModelRoute::modelId).toList();
    }

    @Test
    void autoPlanIsTheLadderThenTheFirstRungsFallbacks() {
        RoutePlan plan = withAuto(true, "fast", "big").plan("auto", true);
        assertThat(plan.name()).isEqualTo("auto");
        assertThat(ids(plan.ladder())).containsExactly("fast", "big");
        assertThat(ids(plan.chain())).containsExactly("fast", "big", "local");
        assertThat(plan.canEscalateFrom(plan.chain().get(0))).isTrue();
        assertThat(plan.canEscalateFrom(plan.chain().get(1))).isFalse(); // top rung: its answer stands
        assertThat(plan.canEscalateFrom(plan.chain().get(2))).isFalse();

        assertThat(ids(withAuto(true, "fast", "big").plan("AUTO", false).chain())).containsExactly("fast", "big");
        assertThat(ids(withAuto(false, "fast", "big").plan("auto", true).chain())).containsExactly("local"); // no Groq key
    }

    @Test
    void aNamedModelNeverEscalates() {
        RoutePlan plan = withAuto(true, "fast", "big").plan("fast", true);
        assertThat(plan.name()).isEqualTo("fast");
        assertThat(plan.canEscalateFrom(plan.chain().get(0))).isFalse();
    }

    @Test
    void autoIsCheckedAtStartupAndIs404WhenNotSetUp() {
        assertThatThrownBy(() -> withAuto(true, "fast", "typo")).hasMessageContaining("typo");
        assertThatThrownBy(() -> registry.plan("auto", true)).isInstanceOf(ProviderException.class);
        assertThat(registry.autoAvailable()).isFalse();
    }

    @Test
    void unknownModelIs404() {
        assertThatThrownBy(() -> registry.resolve("nope"))
                .isInstanceOfSatisfying(ProviderException.class, e -> assertThat(e.status()).isEqualTo(HttpStatus.NOT_FOUND));
    }

    @Test
    void providerWithoutKeyIs503AndHiddenFromModelList() {
        assertThatThrownBy(() -> registry.resolve("gemini/gemini-flash-latest"))
                .isInstanceOfSatisfying(ProviderException.class, e -> {
                    assertThat(e.status()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(e.getMessage()).contains("GEMINI_API_KEY");
                });
        ModelRegistry withGemini = new ModelRegistry(
                props(List.of(LOCAL, new ModelEntry("g", "gemini", "gm", 1, 1, null))),
                List.of(new Stub("ollama", true), new Stub("gemini", false)));
        assertThat(withGemini.availableModels()).extracting(ModelEntry::id).containsExactly("local");
    }

    @Test
    void catalogPointingAtUnknownProviderFailsAtStartup() {
        assertThatThrownBy(() -> new ModelRegistry(props(List.of(new ModelEntry("x", "openrouter", "x", 0, 0, null))),
                List.of(new Stub("ollama", true))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("openrouter");
    }

    @Test
    void chainIsPrimaryThenFallbacksSkippingProvidersWithoutKeys() {
        assertThat(registry.resolveChain("fast", true)).extracting(ModelRoute::modelId).containsExactly("fast", "local");
        assertThat(registry.resolveChain("fast", false)).extracting(ModelRoute::modelId).containsExactly("fast");
        assertThat(registry.resolveChain("ollama/qwen3:4b", true)).hasSize(1); // pass-through: no fallbacks

        ModelEntry geminiFirst = new ModelEntry("g", "gemini", "gm", 1, 1, List.of("local"));
        ModelRegistry r = new ModelRegistry(props(List.of(geminiFirst, LOCAL)),
                List.of(new Stub("ollama", true), new Stub("gemini", false)));
        // gemini has no key, so the chain starts at the fallback instead of failing
        assertThat(r.resolveChain("g", true)).extracting(ModelRoute::modelId).containsExactly("local");
    }

    @Test
    void invalidFallbackFailsAtStartup() {
        assertThatThrownBy(() -> new ModelRegistry(props(List.of(new ModelEntry("a", "ollama", "a", 0, 0, List.of("missing")))),
                List.of(new Stub("ollama", true))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("missing");
    }

    @Test
    void costUsesPerMillionTokenPrices() {
        CostCalculator calc = new CostCalculator(props(List.of()));
        assertThat(calc.costUsd(FAST, Usage.of(1_000_000, 500_000))).isEqualTo(0.1 + 0.2, org.assertj.core.data.Offset.offset(1e-12));
        assertThat(calc.costUsd(null, Usage.of(10, 10))).isNull();
        assertThat(calc.toInr(1.0)).isEqualTo(88.0);
    }
}
