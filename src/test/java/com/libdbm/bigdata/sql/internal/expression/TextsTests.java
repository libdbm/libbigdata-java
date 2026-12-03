package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.StringColumn;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The string kernels over whole columns give the values the row kernels give, over
 * random values with nulls, ASCII, multi-byte and astral letters, and letters whose case changes their byte length.
 */
class TextsTests {

    private static final String[] LETTERS = {"a", "Z", "é", "É", "ß", "İ", "€",
            "𐐀", "1", " "};

    private static List<String> values(final Random random, final int rows) {
        final var out = new ArrayList<String>(rows);
        for (var i = 0; i < rows; i++) {
            if (random.nextInt(6) == 0) {
                out.add(null);
                continue;
            }
            final var text = new StringBuilder();
            for (var j = random.nextInt(7); j > 0; j--) {
                text.append(LETTERS[random.nextInt(LETTERS.length)]);
            }
            out.add(text.toString());
        }
        return out;
    }

    private static String cased(final String text, final boolean upper) {
        final var out = new StringBuilder();
        text.codePoints().forEach(point -> out.appendCodePoint(upper ? Character.toUpperCase(point)
                : Character.toLowerCase(point)));
        return out.toString();
    }

    @Test
    void testEachKernelGivesTheRowKernelsValues() {
        final var random = new Random(11);
        for (var round = 0; round < 50; round++) {
            final var rows = 1 + random.nextInt(40);
            final var left = values(random, rows);
            final var right = values(random, rows);
            final var a = ok(StringColumn.of("a", left, true));
            final var b = ok(StringColumn.of("b", right, true));
            final var lengths = new ArrayList<Object>();
            final var joined = new ArrayList<Object>();
            final var upper = new ArrayList<Object>();
            final var lower = new ArrayList<Object>();
            for (var i = 0; i < rows; i++) {
                final var x = left.get(i);
                final var y = right.get(i);
                lengths.add(x == null ? null : x.codePoints().count());
                joined.add(x == null || y == null ? null : x + y);
                upper.add(x == null ? null : cased(x, true));
                lower.add(x == null ? null : cased(x, false));
            }
            assertEquals(lengths, ok(Texts.lengths(List.of(a), rows)).values());
            assertEquals(joined, ok(Texts.joins(List.of(a, b), rows)).values());
            assertEquals(upper, ok(Texts.cased(List.of(a), rows, true)).values());
            assertEquals(lower, ok(Texts.cased(List.of(a), rows, false)).values());
        }
    }
}
