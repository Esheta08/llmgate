package dev.llmgate.cache;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Pairs from scripts/cache_threshold_eval.py: the guard must separate the look-alikes and keep the paraphrases. */
class PromptGuardTest {

    @ParameterizedTest(name = "different: {0} | {1}")
    @CsvSource(delimiter = '|', value = {
            "What year did World War 1 start? | What year did World War 2 start?",
            "Convert 100 USD to INR. | Convert 100 EUR to INR.",
            "Translate 'good morning' into Spanish. | Translate 'good morning' into French.",
            "What is 15% of 200? | What is 20% of 200?",
            "What is p95 latency? | What is p99 latency?",
            "How do I install Python on Windows? | How do I install Python on macOS?",
            "Who wrote Hamlet? | Who wrote Macbeth?",
            "Is 17 a prime number? | Is 21 a prime number?",
            "Summarise 'the cat sat' | Summarise 'the dog ran'",
    })
    void separatesPromptsThatNeedDifferentAnswers(String a, String b) {
        assertThat(PromptGuard.key(a)).isNotEqualTo(PromptGuard.key(b));
    }

    @ParameterizedTest(name = "same: {0} | {1}")
    @CsvSource(delimiter = '|', value = {
            "What is the capital of France? | Which city is France's capital?",
            "What does idempotent mean in APIs? | Define idempotency for an API.",
            "What is the GDP of India? | How big is India's GDP?",
            "Explain what Docker is. | What is Docker and what is it used for?",
            "What is the difference between TCP and UDP? | TCP vs UDP: what's the difference?",
            "How do I reverse a list in Python? | What's the way to reverse a Python list?",
            "Why is the sky blue? | What makes the sky look blue?",
            "Explain exponential backoff. | What is exponential backoff?",
    })
    void keepsParaphrasesTogether(String a, String b) {
        assertThat(PromptGuard.key(a)).isEqualTo(PromptGuard.key(b));
    }

    @ParameterizedTest(name = "swap: {0} | {1}")
    @CsvSource(delimiter = '|', value = {
            "How do I undo the last git commit? | How do I undo the last git push?",
            "How do I reverse a list in Python? | How do I sort a list in Python?",
            "Write a haiku about autumn. | Write a haiku about spring.",
            "What is the boiling point of water? | What is the freezing point of water?",
            "What is a SQL inner join? | What is a SQL left join?",
            "How do I revert a commit? | How do I reverse a commit?",
            // shared boilerplate cancels out
            "How do I undo the last git commit? Answer in two sentences. | How do I undo the last git push? Answer in two sentences.",
    })
    void flagsOneOrTwoWordSwaps(String a, String b) {
        assertThat(PromptGuard.isWordSwap(a, b)).isTrue();
    }

    @ParameterizedTest(name = "not a swap: {0} | {1}")
    @CsvSource(delimiter = '|', value = {
            "What is a vector database? | Explain vector databases.",
            "Why is the sky blue? | What makes the sky look blue?",
            "What is the capital of France? | Which city is France's capital?",
            "What is the difference between TCP and UDP? | TCP vs UDP: what's the difference?",
            "How do I reverse a list in Python? | What's the way to reverse a Python list?",
            "Explain exponential backoff. | What is exponential backoff?",
            "What is Docker? | What is Docker?",
            "How is HTTPS different from HTTP? | What is the difference between HTTP and HTTPS?",
            "What does idempotent mean in APIs? | Define idempotency for an API.",
    })
    void letsParaphrasesThrough(String a, String b) {
        assertThat(PromptGuard.isWordSwap(a, b)).isFalse();
    }
}
