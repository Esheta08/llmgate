package dev.llmgate.provider.gemini;

import java.util.List;

import org.junit.jupiter.api.Test;

import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatCompletionResponse;
import dev.llmgate.api.dto.ChatMessage;
import dev.llmgate.provider.ProviderException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeminiAdapterTest {

    private static ChatCompletionRequest req(ChatMessage... messages) {
        return new ChatCompletionRequest("m", List.of(messages), null, null, null, null, null);
    }

    @Test
    void systemMessagesBecomeSystemInstructionAndAssistantBecomesModel() {
        GeminiDtos.Request g = GeminiAdapter.toGemini(req(
                new ChatMessage("system", "Rule 1"),
                new ChatMessage("user", "Q1"),
                new ChatMessage("assistant", "A1"),
                new ChatMessage("system", "Rule 2"),
                new ChatMessage("user", "Q2")));

        assertThat(g.systemInstruction().parts().get(0).text()).isEqualTo("Rule 1\n\nRule 2");
        assertThat(g.contents()).extracting(GeminiDtos.Content::role).containsExactly("user", "model", "user");
        assertThat(g.generationConfig()).isNull();
    }

    @Test
    void consecutiveSameRoleTurnsAreMerged() {
        GeminiDtos.Request g = GeminiAdapter.toGemini(req(new ChatMessage("user", "a"), new ChatMessage("user", "b")));
        assertThat(g.contents()).hasSize(1);
        assertThat(g.contents().get(0).parts()).extracting(GeminiDtos.Part::text).containsExactly("a", "b");
    }

    @Test
    void onlySystemMessagesIsABadRequest() {
        assertThatThrownBy(() -> GeminiAdapter.toGemini(req(new ChatMessage("system", "x"))))
                .isInstanceOf(ProviderException.class)
                .hasMessageContaining("at least one user");
    }

    @Test
    void finishReasonsMapToOpenAiWords() {
        assertThat(GeminiAdapter.finishReason("STOP")).isEqualTo("stop");
        assertThat(GeminiAdapter.finishReason("MAX_TOKENS")).isEqualTo("length");
        assertThat(GeminiAdapter.finishReason("SAFETY")).isEqualTo("content_filter");
        assertThat(GeminiAdapter.finishReason(null)).isEqualTo("stop");
    }

    @Test
    void blockedPromptGivesEmptyContentFilteredAnswer() {
        ChatCompletionResponse r = GeminiAdapter.toOpenAi(new GeminiDtos.Response(null,
                new GeminiDtos.UsageMetadata(7, null, null), new GeminiDtos.PromptFeedback("SAFETY"), null), "gm");
        assertThat(r.model()).isEqualTo("gm");
        assertThat(r.choices().get(0).finishReason()).isEqualTo("content_filter");
        assertThat(r.choices().get(0).message().content()).isEmpty();
        assertThat(r.usage().promptTokens()).isEqualTo(7);
    }
}
