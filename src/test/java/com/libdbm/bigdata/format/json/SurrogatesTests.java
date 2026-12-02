package com.libdbm.bigdata.format.json;

import org.junit.jupiter.api.Test;

import java.util.Random;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The surrogate pre-check is a loop over the text with the regular expression's meaning: a UTF-16 surrogate code unit,
 * or an escape {@code \\u} of one, found where the expression finds it.
 */
class SurrogatesTests {

    /**
     * The regular expression the loop must agree with.
     */
    private static final Pattern REFERENCE = Pattern.compile("\\\\u[dD][89a-fA-F]|[\\uD800-\\uDFFF]");

    private static final String[] PIECES = {"a", "\\", "u", "d", "D", "8", "b", "F", "0", "\"", "\uD83D", "\uDE00",
            "é", "\\u", "\\ud8", "\\uDc"};

    @Test
    void testTheLoopFindsWhatTheExpressionFinds() {
        final var random = new Random(17);
        for (var round = 0; round < 50_000; round++) {
            final var text = new StringBuilder();
            for (var i = random.nextInt(8); i > 0; i--) {
                text.append(PIECES[random.nextInt(PIECES.length)]);
            }
            final var value = text.toString();
            assertEquals(REFERENCE.matcher(value).find(), Records.surrogates(value), value);
        }
    }
}
