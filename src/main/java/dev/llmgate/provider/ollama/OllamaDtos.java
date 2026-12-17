package dev.llmgate.provider.ollama;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/** Ollama's native /api/chat shapes. See https://github.com/ollama/ollama/blob/main/docs/api.md */
final class OllamaDtos {

    private OllamaDtos() {
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    record ChatRequest(String model, List<Message> messages, boolean stream, Options options) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record Message(String role, String content) {
    }

    /** Ollama calls max_tokens "num_predict" and puts sampling settings under "options". */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record Options(Double temperature, @JsonProperty("top_p") Double topP, @JsonProperty("num_predict") Integer numPredict) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record ChatResponse(
            String model,
            Message message,
            Boolean done,
            @JsonProperty("done_reason") String doneReason,
            @JsonProperty("prompt_eval_count") Integer promptEvalCount,
            @JsonProperty("eval_count") Integer evalCount,
            String error) {
    }
}
