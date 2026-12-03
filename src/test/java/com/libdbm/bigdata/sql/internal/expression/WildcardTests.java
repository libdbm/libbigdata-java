package com.libdbm.bigdata.sql.internal.expression;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The LIKE matcher: its shaped forms on UTF-8 bytes agree with a reference matcher over code points, over random text
 * and patterns with multi-byte and astral characters.
 */
class WildcardTests {

    /**
     * Text from a small alphabet, so matches are common: ASCII, a two-byte, a three-byte and a four-byte letter.
     */
    private static final String[] ALPHABET = {"a", "b", "é", "€", "😀"};

    /**
     * The reference matcher: code points, greedy, backtracking to the last run.
     */
    private static boolean reference(final String value, final String pattern) {
        final var text = value.codePoints().toArray();
        final var glob = pattern.codePoints().toArray();
        var i = 0;
        var j = 0;
        var star = -1;
        var mark = 0;
        while (i < text.length) {
            if (j < glob.length && glob[j] != '%' && (glob[j] == '_' || glob[j] == text[i])) {
                i++;
                j++;
            } else if (j < glob.length && glob[j] == '%') {
                star = j++;
                mark = i;
            } else if (star >= 0) {
                j = star + 1;
                i = ++mark;
            } else {
                return false;
            }
        }
        while (j < glob.length && glob[j] == '%') {
            j++;
        }
        return j == glob.length;
    }

    private static String text(final Random random, final int most) {
        final var out = new StringBuilder();
        final var length = random.nextInt(most + 1);
        for (var i = 0; i < length; i++) {
            out.append(ALPHABET[random.nextInt(ALPHABET.length)]);
        }
        return out.toString();
    }

    private static String pattern(final Random random) {
        final var out = new StringBuilder();
        final var length = random.nextInt(6);
        for (var i = 0; i < length; i++) {
            final var pick = random.nextInt(ALPHABET.length + 2);
            out.append(pick == ALPHABET.length ? "%" : pick == ALPHABET.length + 1 ? "_" : ALPHABET[pick]);
        }
        return out.toString();
    }

    @Test
    void testEveryShapeAgreesWithTheCodePointMatcher() {
        final var random = new Random(7);
        for (var round = 0; round < 20_000; round++) {
            final var value = text(random, 8);
            final var pattern = pattern(random);
            final var expected = reference(value, pattern);
            final var compiled = Wildcard.like(pattern);
            final var bytes = ("x" + value + "y").getBytes(StandardCharsets.UTF_8);
            assertEquals(expected, compiled.matches(bytes, 1, bytes.length - 1), value + " LIKE " + pattern);
            assertEquals(expected, compiled.matches(value), value + " LIKE " + pattern);
        }
    }

    @Test
    void testTheShapesOfALiteralPattern() {
        final var bytes = "n12".getBytes(StandardCharsets.UTF_8);
        assertTrue(Wildcard.like("n1%").matches(bytes, 0, 3));
        assertTrue(Wildcard.like("%12").matches(bytes, 0, 3));
        assertTrue(Wildcard.like("%1%").matches(bytes, 0, 3));
        assertTrue(Wildcard.like("n12").matches(bytes, 0, 3));
        assertTrue(Wildcard.like("%").matches(bytes, 0, 0));
        assertFalse(Wildcard.like("n1").matches(bytes, 0, 3));
        assertFalse(Wildcard.like("12%").matches(bytes, 0, 3));
        // A two-byte letter is one character to _, whatever its bytes.
        assertTrue(Wildcard.like("_").matches("é".getBytes(StandardCharsets.UTF_8), 0, 2));
    }
}
