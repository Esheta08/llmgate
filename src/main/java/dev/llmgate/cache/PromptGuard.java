package dev.llmgate.cache;

import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Two checks for what embeddings miss, both measured in scripts/cache_threshold_eval.py.
 * <p>
 * <b>{@link #key}</b>: the details that change the answer: numbers, quoted text and names. "What year did World War 1 start?" vs "...World War 2..." score 0.90 similar;
 * "Translate 'good morning' into Spanish" vs "...French" 0.89. Two prompts may share a cached answer
 * only if their guard keys are equal (checked in SQL, next to the similarity threshold).
 * <p>
 * A "name" is any word with a capital letter, except a sentence's ordinary capitalised first word
 * ("What", "Explain"): "Python", "USD", "macOS", "France". Possessives and acronym plurals are
 * normalised ("France's" = "France", "APIs" = "API") so that paraphrases still match.
 * Measured in scripts/cache_threshold_eval.py.
 */
public final class PromptGuard {

    private static final Pattern NUMBER = Pattern.compile("\\d+(?:[.,]\\d+)*");
    private static final Pattern QUOTED = Pattern.compile("[\"'‘“]([^\"'’”]{1,80})[\"'’”]");
    private static final Pattern WORD = Pattern.compile("[\\p{L}][\\p{L}\\p{N}_'’-]*");
    private static final Pattern SENTENCE_END = Pattern.compile("[.?!:]\\s*$");
    private static final Pattern POSSESSIVE = Pattern.compile("['’]s$");

    /** Words that carry no topic: question forms, articles, pronouns, "explain", "vs"... */
    private static final Set<String> STOP = Set.of(("a an the is are was were be been being do does did i you your my me "
            + "we our it its this that these those of in on at to for from by with about as into than then and or but if "
            + "so what which who whom whose why how when where can could should would will shall may might must please "
            + "tell give explain define describe whats there way vs versus between many much number some any just like")
            .split(" "));
    /** Words sharing this many leading letters count as one word: "difference"/"different", "idempotent"/"idempotency". */
    private static final int SAME_STEM = 6;
    private static final Pattern WORDS = Pattern.compile("[a-z0-9]+");

    private PromptGuard() {
    }

    /**
     * <b>Word swap</b>: true when each prompt has one or two content words the other lacks, as in
     * "undo the last git <i>commit</i>" / "...git <i>push</i>" or "<i>reverse</i> a list" / "<i>sort</i> a list".
     * That is the shape of a look-alike question with a different answer, and embeddings rate it very
     * similar (0.93 for the git pair once both share an instruction like "Answer in two sentences").
     * Paraphrases usually reword more, or only add words. Shared text cancels out, so unlike a similarity
     * threshold this check doesn't drift when every prompt carries the same boilerplate.
     */
    public static boolean isWordSwap(String a, String b) {
        Set<String> x = contentWords(a);
        Set<String> y = contentWords(b);
        Set<String> onlyA = new HashSet<>(x);
        onlyA.removeAll(y);
        Set<String> onlyB = new HashSet<>(y);
        onlyB.removeAll(x);
        // Different forms of one word are not a swap. (6 letters: "revert" and "reverse" share only 5.)
        onlyA.removeIf(w -> y.stream().anyMatch(v -> sameStem(w, v)));
        onlyB.removeIf(w -> x.stream().anyMatch(v -> sameStem(w, v)));
        return onlyA.size() >= 1 && onlyA.size() <= 2 && onlyB.size() >= 1 && onlyB.size() <= 2;
    }

    private static boolean sameStem(String a, String b) {
        return a.length() >= SAME_STEM && b.length() >= SAME_STEM && a.regionMatches(0, b, 0, SAME_STEM);
    }

    static Set<String> contentWords(String text) {
        Set<String> out = new HashSet<>();
        Matcher m = WORDS.matcher(POSSESSIVE_ANY.matcher(text.toLowerCase(Locale.ROOT)).replaceAll(""));
        while (m.find()) {
            String w = m.group();
            if (STOP.contains(w)) {
                continue;
            }
            // Just enough stemming to match "databases"/"database", "queries"/"query", "boiling"/"boil".
            if (w.length() > 4 && w.endsWith("ies")) {
                w = w.substring(0, w.length() - 3) + "y";
            } else if (w.length() > 3 && w.endsWith("s") && !w.endsWith("ss")) {
                w = w.substring(0, w.length() - 1);
            }
            if (w.length() > 5 && w.endsWith("ing")) {
                w = w.substring(0, w.length() - 3);
            } else if (w.length() > 4 && w.endsWith("ed")) {
                w = w.substring(0, w.length() - 2);
            }
            out.add(w);
        }
        return out;
    }

    private static final Pattern POSSESSIVE_ANY = Pattern.compile("['’]s\\b");

    /** Sorted, lower-cased, joined: equal strings = the prompts agree on every number, quote and name. */
    public static String key(String text) {
        TreeSet<String> key = new TreeSet<>();
        Matcher m = NUMBER.matcher(text);
        while (m.find()) {
            key.add(m.group());
        }
        m = QUOTED.matcher(text);
        while (m.find()) {
            key.add(m.group(1).toLowerCase(Locale.ROOT));
        }
        m = WORD.matcher(text);
        while (m.find()) {
            String w = m.group();
            if (w.equals("I") || w.chars().noneMatch(Character::isUpperCase)) {
                continue;
            }
            boolean sentenceStart = m.start() == 0 || SENTENCE_END.matcher(text.substring(0, m.start())).find();
            String rest = w.substring(1);
            if (sentenceStart && rest.equals(rest.toLowerCase(Locale.ROOT))) {
                continue; // an ordinary first word, not a name
            }
            w = POSSESSIVE.matcher(w).replaceFirst("");
            if (w.length() > 2 && w.endsWith("s") && isUpper(w.substring(0, w.length() - 1))) {
                w = w.substring(0, w.length() - 1); // APIs -> API
            }
            key.add(w.toLowerCase(Locale.ROOT));
        }
        return String.join("\u001f", key);
    }

    private static boolean isUpper(String s) {
        return s.chars().allMatch(c -> !Character.isLetter(c) || Character.isUpperCase(c));
    }
}
