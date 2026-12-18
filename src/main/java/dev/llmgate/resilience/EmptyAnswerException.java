package dev.llmgate.resilience;

import org.springframework.http.HttpStatus;

import dev.llmgate.api.dto.Usage;
import dev.llmgate.provider.ProviderException;

/**
 * The model answered, but with nothing in it: it used the whole max_tokens budget on hidden reasoning
 * (finish_reason "length", no text). Raised only when a stronger model is next in the "auto" ladder.
 * Not the provider's fault, so it is neither retried nor counted by the circuit breaker, but the call is
 * still billed: {@link #usage()} says for how much.
 */
public final class EmptyAnswerException extends ProviderException {

    public static final String CODE = "empty_answer";

    private final transient Usage usage;

    public EmptyAnswerException(String provider, Usage usage) {
        super(provider, HttpStatus.BAD_GATEWAY, 200, "The model spent its whole token budget without writing an answer", null);
        this.usage = usage;
    }

    public Usage usage() {
        return usage;
    }

    @Override
    public boolean isTransient() {
        return false;
    }

    @Override
    public String openAiCode() {
        return CODE;
    }
}
