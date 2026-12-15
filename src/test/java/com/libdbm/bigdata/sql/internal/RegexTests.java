package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Tests {@link Regex}, the regular-expression engine behind REGEXP_MATCHES, REGEXP_REPLACE and REGEXP_EXTRACT: RE2's
 * syntax and leftmost-first matching, in time linear in the text.
 */
class RegexTests {

    private static final List<String> ATOMS = List.of("a", "b", ".", "[ab]", "[^a]", "\\d", "c");
    private static final List<String> QUANTIFIERS = List.of("", "", "*", "+", "?", "{1,2}", "*?", "+?");

    /**
     * The first match of {@code pattern} in {@code text}, as its text and its groups'.
     */
    private static List<String> find(final String pattern, final String text, final boolean ignoreCase) {
        final var regex = ok(Regex.compile(pattern, ignoreCase, false));
        final var runes = text.codePoints().toArray();
        final var match = regex.find(runes, 0);
        if (match == null) {
            return null;
        }
        final var out = new ArrayList<String>();
        for (var group = 0; group <= regex.groups(); group++) {
            out.add(match[2 * group] < 0 ? null
                    : new String(runes, match[2 * group], match[2 * group + 1] - match[2 * group]));
        }
        return out;
    }

    private static List<String> find(final String pattern, final String text) {
        return find(pattern, text, false);
    }

    private static List<String> list(final String... values) {
        return Arrays.asList(values);
    }

    private static void fails(final String pattern, final String why) {
        assertEquals(why, failsWith(Regex.compile(pattern), Kind.INVALID).message());
    }

    private static String pattern(final Random random, final int depth) {
        final var parts = new StringBuilder();
        for (var i = random.nextInt(3) + 1; i > 0; i--) {
            if (depth > 0 && random.nextInt(4) == 0) {
                parts.append('(').append(pattern(random, depth - 1)).append(')');
                continue;
            }
            parts.append(ATOMS.get(random.nextInt(ATOMS.size())))
                    .append(QUANTIFIERS.get(random.nextInt(QUANTIFIERS.size())));
        }
        return random.nextInt(5) == 0 ? parts + "|" + pattern(random, Math.max(depth - 1, 0)) : parts.toString();
    }

    @Test
    void testLiteralsClassesAnchorsAndGroups() {
        assertEquals(list("bc"), find("b.", "abc"));
        assertNull(find("^b", "abc"));
        assertEquals(list("a.b"), find("a\\.b", "a.b"));
        assertEquals(list("12"), find("\\d{2}", "ab12"));
        assertEquals(list("world"), find("\\bworld\\b", "hello world"));
        assertEquals(list("b", "b"), find("(?P<x>b)", "ab"));
        assertEquals(list("abc"), find("[[:alpha:]]+", "abc1"));
        assertEquals(list("a"), find("[^0-9]+", "a1b2"));
        assertEquals(list("bc", "b", "c"), find("(b)(c)", "abc"));
        assertEquals(list("b", null), find("(z)?b", "abc"));
        assertNull(find("^\\w$", "é"));
        assertEquals(list("x"), find("x", "a😀x"));
        assertEquals(list("😀x"), find(".x", "a😀x"));
    }

    @Test
    void testLeftmostFirstPriorityGreedyAndLazy() {
        assertEquals(list(""), find("a*?", "aaa"));
        assertEquals(list("abab", "ab"), find("(ab)+", "abab"));
        assertEquals(list("a"), find("a|ab", "ab"));
        assertEquals(list("ab"), find("ab|a", "ab"));
        assertEquals(list("aaa"), find("a{2,3}", "aaaa"));
        assertEquals(list("aa"), find("a{2,3}?", "aaaa"));
        assertEquals(list("", ""), find("(a*)*", "b"));
    }

    // Each as RE2 answers it (through DuckDB): a loop whose body can match empty is RE2's `(x+)?`, which a
    // backtracking engine reads differently.
    @Test
    void testLoopsOverABodyThatCanMatchEmptyAsRE2HasThem() {
        assertEquals(list("ab", "ab", "a"), find("(([ab]*?)*b)+?", "abab"));
        assertEquals(list("bab", "ab", "a"), find("b(([ab]*?)*b+)+?", "bcbabab"));
        assertEquals(list("ab"), find("(?:(?:a*?)*b)+?", "abab"));
    }

    @Test
    void testFlags() {
        assertEquals(list("y"), find("(?i)Y", "xyz"));
        assertEquals(list("b"), find("B", "abc", true));
        assertNull(find("a.b", "a\nb"));
        assertEquals(list("a\nb"), find("(?s)a.b", "a\nb"));
        assertEquals(list("b"), find("(?m)^b", "a\nb"));
    }

    /**
     * {@code (?i)} folds each literal and class by its Unicode case-folding orbit, as RE2 folds it: the long s with s,
     * the Kelvin sign with k, final sigma with sigma, the title-case DŽ with its other cases. A dotted capital I is
     * in no orbit of i (CaseFolding gives it only a full and a Turkic folding), and ASCII folds as before.
     */
    @Test
    void testIgnoringCaseFoldsByUnicodeOrbit() {
        assertEquals(list("\u017F"), find("(?i)s", "\u017F"));
        assertEquals(list("S"), find("(?i)\u017F", "S"));
        assertEquals(list("\u212A"), find("(?i)k", "\u212A"));
        assertEquals(list("\u03C2"), find("(?i)\u03A3", "\u03C2"));
        assertEquals(list("\u01C5"), find("(?i)\u01C6", "\u01C5"));
        assertEquals(list("\u212A"), find("(?i)[a-z]", "\u212A"));
        assertEquals(list("\u017F"), find("(?i)[r-t]", "\u017F"));
        assertEquals(list("\u1E9E"), find("(?i)\u00DF", "\u1E9E"));
        assertNull(find("(?i)i", "\u0130"));
        assertNull(find("(?i)[^k]", "\u212A"));
        assertEquals(list("aBc"), find("(?i)AbC", "xaBcx"));
    }

    @Test
    void testErrorsSayWhatIsWrongAsRE2Does() {
        fails("(", "missing ): (");
        fails("a{1001}", "invalid repetition size: {1001}");
        fails("(a)\\1", "invalid escape sequence: \\1");
        fails("*a", "missing argument to repetition operator: *a");
        fails("[a", "missing ]: [a");
        failsWith(Regex.compile("a".repeat(Regex.MAX_PATTERN + 1)), Kind.INVALID);
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void testAPatternThatBacktracksExponentiallyRunsInLinearTime() {
        final var text = ("a".repeat(20000) + "!").codePoints().toArray();
        assertNull(ok(Regex.compile("(a*)*b")).find(text, 0));
        assertNull(ok(Regex.compile("(a|aa)+$")).find(text, 0));
    }

    /**
     * {@code (a*)*b} runs away in {@code java.util.regex} over a run of 30 {@code a}s; here it is linear.
     */
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void testANestedLoopOverALongRunFinishes() {
        final var text = ("a".repeat(100_000) + "c").codePoints().toArray();
        final var regex = ok(Regex.compile("(a*)*b"));
        assertNull(regex.find(text, 0));
        assertNull(ok(Regex.compile("(?:a+)+$x")).find(text, 0));
    }

    /**
     * Positions count code points: a surrogate pair is one character.
     */
    @Test
    void testPositionsCountCodePoints() {
        final var text = "😀😀ab".codePoints().toArray();
        final var match = ok(Regex.compile("(b)")).find(text, 0);
        assertEquals(List.of(3, 4, 3, 4), Arrays.stream(match).boxed().toList());
        assertEquals(list("😀😀"), find("^..", "😀😀ab"));
        assertEquals(list("😀a"), find("[😀]a", "😀😀ab"));
        assertEquals(list("😀"), find("[\\x{1F600}-\\x{1F601}]", "x😀"));
        // A literal astral character before a class: the pattern is searched by code point, never by UTF-16 unit.
        assertEquals(list("😀a"), find("😀[[:alpha:]]", "😀a"));
    }

    /**
     * A hex escape is hex digits only, as RE2 reads it, never a sign or spaces.
     */
    @Test
    void testAHexEscapeIsHexDigitsOnly() {
        assertEquals(list("A"), find("\\x41", "A"));
        assertEquals(list("A"), find("\\x{41}", "A"));
        fails("\\x{-1}", "invalid escape sequence: \\x-1");
        fails("\\x{ 41}", "invalid escape sequence: \\x 41");
        fails("\\x+1", "invalid escape sequence: \\x+1");
        fails("\\x{110000}", "invalid escape sequence: \\x110000");
        fails("a{99999999999999999999}", "invalid repetition size: {99999999999999999999}");
    }

    // Over the constructs both read the same way, java.util.regex (which backtracks, with the same leftmost-first
    // priority) is an oracle: a quantifier applies to a character or class, never
    // to a group, whose empty iterations a backtracking engine and RE2 treat differently. The generator reads no
    // pattern the two read differently: the atoms, the quantifiers, groups and alternation mean the same in both.
    @Test
    void testAgreesWithRegExpOnRandomPatterns() {
        final var random = new Random(124);
        for (var n = 0; n < 2000; n++) {
            final var source = pattern(random, 2);
            final var text = new StringBuilder();
            for (var i = random.nextInt(8); i > 0; i--) {
                text.append("abc1".charAt(random.nextInt(4)));
            }
            final var matcher = Pattern.compile(source).matcher(text);
            final List<String> expected;
            if (matcher.find()) {
                expected = new ArrayList<>();
                for (var group = 0; group <= matcher.groupCount(); group++) {
                    expected.add(matcher.group(group));
                }
            } else {
                expected = null;
            }
            assertEquals(expected, find(source, text.toString()), "/" + source + "/ on \"" + text + "\"");
        }
    }

    @Test
    void testMatchingWithoutGroupsAgreesWithFind() {
        final var random = new Random(125);
        for (var n = 0; n < 2000; n++) {
            final var source = (random.nextInt(4) == 0 ? "^" : "") + pattern(random, 2)
                    + (random.nextInt(4) == 0 ? "$" : "");
            final var text = new StringBuilder();
            for (var i = random.nextInt(8); i > 0; i--) {
                text.append("abc1".charAt(random.nextInt(4)));
            }
            final var regex = ok(Regex.compile(source));
            final var runes = text.toString().codePoints().toArray();
            for (final var anchored : new boolean[]{false, true}) {
                assertEquals(regex.find(runes, 0, anchored, -1) != null, regex.matches(runes, anchored),
                        "/" + source + "/ on \"" + text + "\", anchored " + anchored);
            }
        }
    }
}
