package dev.llmgate.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import dev.llmgate.chaos.ChaosAdapter;
import dev.llmgate.chaos.ChaosState;
import dev.llmgate.provider.ProviderAdapter;
import dev.llmgate.provider.gemini.GeminiAdapter;
import dev.llmgate.provider.ollama.OllamaAdapter;
import dev.llmgate.provider.openai.OpenAiCompatibleAdapter;

/**
 * Creates one adapter per provider. Adding a provider = one adapter class + one bean here + config.
 * With llmgate.chaos.enabled=true (local experiments only), each adapter is wrapped so faults can be injected.
 */
@Configuration
public class ProvidersConfig {

    @Bean
    ProviderAdapter ollamaAdapter(GatewayProperties props, ChaosState chaos) {
        return wrap(new OllamaAdapter(props.provider("ollama")), props.provider("ollama"), chaos);
    }

    /** Groq speaks the OpenAI format natively, so it needs no translation layer. */
    @Bean
    ProviderAdapter groqAdapter(GatewayProperties props, ChaosState chaos) {
        return wrap(new OpenAiCompatibleAdapter("groq", props.provider("groq")), props.provider("groq"), chaos);
    }

    @Bean
    ProviderAdapter geminiAdapter(GatewayProperties props, ChaosState chaos) {
        return wrap(new GeminiAdapter(props.provider("gemini")), props.provider("gemini"), chaos);
    }

    private static ProviderAdapter wrap(ProviderAdapter adapter, GatewayProperties.Provider config, ChaosState chaos) {
        return chaos.enabled() ? new ChaosAdapter(adapter, chaos, config.timeout()) : adapter;
    }
}
