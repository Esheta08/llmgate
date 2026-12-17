package dev.llmgate.cache;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.llmgate.api.dto.ChatCompletionRequest;
import dev.llmgate.api.dto.ChatMessage;
import tools.jackson.databind.json.JsonMapper;

/**
 * What identifies "the same request". The stream flag is deliberately left out: a stored answer can be
 * sent as JSON or as a stream. The model is the one asked for (after resolving aliases), so
 * "llama3.2:1b" and "ollama/llama3.2:1b" share entries only if they resolve to the same catalog id.
 */
final class CacheKeys {

    /** Bump to invalidate every stored entry after a change to what is hashed. */
    private static final int VERSION = 1;

    /** For the semantic layer: which entries may be compared, and the prompt to embed. */
    record SemanticScope(String modelId, String contextHash, String guardKey, String prompt) {
    }

    private final JsonMapper json;

    CacheKeys(JsonMapper json) {
        this.json = json;
    }

    /** Hash of everything that shapes the answer: model, every message, and the sampling settings. */
    String exact(ChatCompletionRequest request, String modelId) {
        Map<String, Object> key = settings(request, modelId);
        key.put("messages", request.messages().stream().map(m -> List.of(m.role(), m.content())).toList());
        return sha256(json.writeValueAsString(key));
    }

    /**
     * Only single-turn prompts: system messages, then exactly one user message. In a longer conversation
     * the last message ("and in Java?") means nothing without the turns before it, so similar last
     * messages don't mean similar requests. Returns null when the request doesn't qualify.
     */
    SemanticScope semantic(ChatCompletionRequest request, String modelId, int maxPromptChars) {
        List<String> system = new ArrayList<>();
        String user = null;
        for (ChatMessage m : request.messages()) {
            if ("system".equals(m.role()) && user == null) {
                system.add(m.content());
            } else if ("user".equals(m.role()) && user == null) {
                user = m.content();
            } else {
                return null; // assistant turns, a second user turn, or a system message after the user's
            }
        }
        if (user == null || user.isBlank() || user.length() > maxPromptChars) {
            return null;
        }
        Map<String, Object> scope = settings(request, modelId);
        scope.put("system", system);
        String prompt = user.strip();
        return new SemanticScope(modelId, sha256(json.writeValueAsString(scope)), PromptGuard.key(prompt), prompt);
    }

    private static Map<String, Object> settings(ChatCompletionRequest request, String modelId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("v", VERSION);
        m.put("model", modelId);
        m.put("temperature", request.temperature());
        m.put("top_p", request.topP());
        m.put("max_tokens", request.maxTokens());
        return m;
    }

    static String sha256(String s) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
