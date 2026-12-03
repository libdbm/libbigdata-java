package com.libdbm.bigdata.util;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests {@link JSON}'s reading and writing, against expected values captured from a reference JSON codec.
 */
class JSONTests {

    /**
     * {@code levels} lists, each the only element of the one around it.
     */
    private static Object nest(final int levels) {
        Object deep = List.of();
        for (var i = 1; i < levels; i++) {
            deep = List.of(deep);
        }
        return deep;
    }

    @Test
    void testDoublesAreWritten() {
        final Map<Double, String> cases = new LinkedHashMap<>();
        cases.put(1.0, "1.0");
        cases.put(100.0, "100.0");
        cases.put(0.5, "0.5");
        cases.put(1e21, "1e+21");
        cases.put(1.5e21, "1.5e+21");
        cases.put(1e-7, "1e-7");
        cases.put(1.5e-7, "1.5e-7");
        cases.put(1e-6, "0.000001");
        cases.put(123.456, "123.456");
        cases.put(-0.0, "-0.0");
        cases.put(1e20, "100000000000000000000.0");
        cases.put(0.1, "0.1");
        cases.put(5e-324, "5e-324");
        cases.put(1.7976931348623157e308, "1.7976931348623157e+308");
        cases.put(12345678.9, "12345678.9");
        cases.forEach((value, text) -> assertEquals(text, JSON.write(value), String.valueOf(value)));
    }

    @Test
    void testWriteIsCompactAndEscapesOnlyWhatItMust() {
        final var map = new LinkedHashMap<String, Object>();
        map.put("a", Arrays.asList(1L, true, null, "x\"\\\n\t\b\f\r\u0001\u001f/\u00e9\ud83d\ude00\u2028"));
        map.put("b", Map.of());
        assertEquals("{\"a\":[1,true,null,\"x\\\"\\\\\\n\\t\\b\\f\\r\\u0001\\u001f/"
                + "\u00e9\ud83d\ude00\u2028\"],\"b\":{}}",
                JSON.write(map));
    }

    @Test
    void testWriteRejectsWhatJSONCannotHold() {
        assertThrows(IllegalArgumentException.class, () -> JSON.write(Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> JSON.write(Double.POSITIVE_INFINITY));
        assertThrows(IllegalArgumentException.class, () -> JSON.write(new Object()));
        assertThrows(IllegalArgumentException.class, () -> JSON.write(Map.of(1, 2)));
    }

    @Test
    void testNumbersDecode() {
        assertEquals(0L, JSON.parse("-0").value());
        assertEquals(0L, JSON.parse("0").value());
        assertEquals(1.0, JSON.parse("1.0").value());
        assertEquals(100.0, JSON.parse("1e2").value());
        assertEquals(100.0, JSON.parse("1E+2").value());
        assertEquals(1.5e-7, JSON.parse("1.5e-7").value());
        assertEquals(1.2345678901234567e19, JSON.parse("12345678901234567890").value());
        assertEquals(Long.MAX_VALUE, JSON.parse("9223372036854775807").value());
        assertEquals(9.223372036854776e18, JSON.parse("9223372036854775808").value());
        assertEquals(Long.MIN_VALUE, JSON.parse("-9223372036854775808").value());
    }

    @Test
    void testStringsObjectsAndArraysDecode() {
        assertEquals("\ud83d\ude00", JSON.parse("\"\\ud83d\\ude00\"").value());
        assertEquals("\u00e9", JSON.parse("\"\\u00e9\"").value());
        // A lone surrogate escape is kept.
        assertEquals("\ud83d", JSON.parse("\"\\ud83d\"").value());
        assertEquals(Map.of("a", 2L), JSON.parse("{\"a\":1,\"a\":2}").value());
        assertEquals(List.of(1L, 2L), JSON.parse(" [1 , 2 ] ").value());
        assertNull(JSON.parse("null").value());
        assertEquals(true, JSON.parse(" true\n").value());
    }

    @Test
    void testObjectsKeepTheirKeyOrder() {
        final var parsed = JSON.parse("{\"z\":1,\"a\":{\"y\":[],\"b\":null}}").value();
        final Map<?, ?> map = assertInstanceOf(Map.class, parsed);
        assertEquals(List.of("z", "a"), new ArrayList<Object>(map.keySet()));
        assertEquals("{\"z\":1,\"a\":{\"y\":[],\"b\":null}}", JSON.write(parsed));
    }

    @Test
    void testMalformedTextIsCorruptAtItsPosition() {
        final Map<String, String> cases = new LinkedHashMap<>();
        cases.put("", "Unexpected end of input (at character 1)");
        cases.put("01", "Unexpected character (at character 2)");
        cases.put("1.", "Unterminated number literal (at character 3)");
        cases.put(".5", "Unexpected character (at character 1)");
        cases.put("-", "Unterminated number literal (at character 2)");
        cases.put("+1", "Unexpected character (at character 1)");
        cases.put("[1,]", "Unexpected character (at character 4)");
        cases.put("{\"a\":1,}", "Unexpected character (at character 8)");
        cases.put("\"\\x\"", "Unrecognized string escape (at character 4)");
        cases.put("tru", "Unexpected end of input (at character 4)");
        cases.put("[1] x", "Unexpected character (at character 5)");
        cases.put("\"a\nb\"", "Control character in string (at character 3)");
        cases.put("NaN", "Unexpected character (at character 1)");
        cases.put("{a:1}", "Unexpected character (at character 2)");
        cases.put("'a'", "Unexpected character (at character 1)");
        cases.put("1e", "Unterminated number literal (at character 3)");
        cases.put("[", "Unexpected end of input (at character 2)");
        cases.forEach((text, message) -> {
            final var error = JSON.parse(text).error();
            assertEquals(Kind.CORRUPT, error.kind(), text);
            assertEquals(message, error.message(), text);
        });
    }

    @Test
    void testNestingPastTheCapIsCorruptNotAStackOverflow() {
        final var deep = "[".repeat(JSON.DEPTH + 1) + "]".repeat(JSON.DEPTH + 1);
        assertEquals(Kind.CORRUPT, JSON.parse(deep).error().kind());
        final var limit = "[".repeat(JSON.DEPTH) + "]".repeat(JSON.DEPTH);
        assertInstanceOf(List.class, JSON.parse(limit).value());
    }

    @Test
    void testTheExactModeKeepsIntegersPastALong() {
        assertEquals(new BigInteger("12345678901234567890"), JSON.parse("12345678901234567890", true).value());
        assertEquals(new BigInteger("-9223372036854775809"), JSON.parse("-9223372036854775809", true).value());
        assertEquals(Long.MAX_VALUE, JSON.parse("9223372036854775807", true).value());
        assertEquals(1.5, JSON.parse("1.5", true).value());
        assertEquals(1e30, JSON.parse("1e30", true).value());
        assertEquals(List.of(new BigInteger("18446744073709551615"), 1L),
                JSON.parse("[18446744073709551615, 1]", true).value());
        // Without it, the integer is read as a double.
        assertEquals(1.2345678901234567e19, JSON.parse("12345678901234567890").value());
    }

    @Test
    void testTheDecimalsModeReadsADecimalADoubleWouldRoundExactly() {
        assertEquals(new Decimal(new BigInteger("12345678901234567890"), 20),
                JSON.parse("0.12345678901234567890", true, true).value());
        assertEquals(new Decimal(new BigInteger("-110000000000000000001"), 20),
                JSON.parse("-1.10000000000000000001", true, true).value());
        // A decimal a double holds stays a double, as does an exponent form.
        assertEquals(1.5, JSON.parse("1.50", true, true).value());
        assertEquals(1.2345678901234568e-1, JSON.parse("0.12345678901234567890e0", true, true).value());
        assertEquals(new BigInteger("12345678901234567890"), JSON.parse("12345678901234567890", true, true).value());
        // Past 48 characters, a double, the integer or decimal read without exact arithmetic.
        assertEquals(1.1111111111111111e48, JSON.parse("1".repeat(49), true, true).value());
        assertEquals(Double.POSITIVE_INFINITY, JSON.parse("9".repeat(400) + ".5", true, true).value());
        // Without it, the exact mode's reading.
        assertEquals(0.12345678901234568, JSON.parse("0.12345678901234567890", true).value());
    }

    @Test
    void testABigIntegerIsWrittenAsItsDigits() {
        assertEquals("[18446744073709551615]", JSON.write(List.of(new BigInteger("18446744073709551615"))));
    }

    @Test
    void testTheIndentedForm() {
        final var map = new LinkedHashMap<String, Object>();
        map.put("a", 1L);
        map.put("b", Arrays.asList(1L, 2L, Collections.singletonMap("c", null)));
        map.put("d", Map.of());
        map.put("e", List.of());
        map.put("f", "x\"y");
        map.put("g", true);
        map.put("h", 1.5);
        map.put("i", Map.of("j", Map.of("k", List.of())));
        assertEquals("""
                {
                  "a": 1,
                  "b": [
                    1,
                    2,
                    {
                      "c": null
                    }
                  ],
                  "d": {},
                  "e": [],
                  "f": "x\\"y",
                  "g": true,
                  "h": 1.5,
                  "i": {
                    "j": {
                      "k": []
                    }
                  }
                }""", JSON.write(map, "  "));
        assertEquals("[]", JSON.write(List.of(), "  "));
        assertEquals("{}", JSON.write(Map.of(), "  "));
        assertEquals("[\n  {},\n  []\n]", JSON.write(List.of(Map.of(), List.of()), "  "));
        assertEquals("\"text\"", JSON.write("text", "  "));
        assertEquals("[\n  1\n]", JSON.write(List.of(1L), "  "));
        assertEquals("{\n\t\"a\": [\n\t\t1\n\t]\n}", JSON.write(Map.of("a", List.of(1L)), "\t"));
    }

    @Test
    void testASinkTakesAnObjectAtTheTopMemberByMember() {
        final var sink = new Recorder();
        final var parsed = JSON.parse(" {\"a\":1,\"b\":{\"c\":[2]},\"a\":3} ", true, true, sink, false);
        assertEquals(sink, parsed.value());
        assertEquals(List.of("open", "a=1", "b={c=[2]}", "a=3", "close"), sink.events);
    }

    @Test
    void testASinkTakesTheObjectElementsOfAnArrayAtTheTopOnlyWhenAsked() {
        final var sink = new Recorder();
        final var parsed = JSON.parse("[{\"a\":1},2,{},[{\"b\":3}]]", true, true, sink, true);
        assertEquals(Arrays.asList(sink, 2L, sink, List.of(Map.of("b", 3L))), parsed.value());
        assertEquals(List.of("open", "a=1", "close", "open", "close"), sink.events);
        final var other = new Recorder();
        assertEquals(List.of(Map.of("a", 1L)), JSON.parse("[{\"a\":1}]", true, true, other, false).value());
        assertEquals(List.of(), other.events);
    }

    @Test
    void testASinkRecordIsClosedOnlyOnceTheTextAfterItIsBlank() {
        final var sink = new Recorder();
        final var parsed = JSON.parse("{\"a\":1} {\"a\":2}", true, true, sink, false);
        assertEquals(Kind.CORRUPT, parsed.error().kind());
        assertEquals("Unexpected character (at character 9)", parsed.error().message());
        assertEquals(List.of("open", "a=1"), sink.events);
    }

    @Test
    void testASinkKeepsTheDepthCap() {
        final var deep = "[".repeat(JSON.DEPTH) + "]".repeat(JSON.DEPTH);
        final var parsed = JSON.parse("{\"a\":" + deep + "}", true, true, new Recorder(), false);
        assertEquals("Nesting deeper than 512 (at character " + (5 + JSON.DEPTH) + ")", parsed.error().message());
        assertEquals(parsed.error().message(), JSON.parse("{\"a\":" + deep + "}").error().message());
    }

    /**
     * Writing is guarded as reading is, so 10,000 nested lists throw rather than overflow.
     */
    @Test
    void testWritingPastTheDepthThrows() {
        assertEquals("[".repeat(JSON.DEPTH) + "]".repeat(JSON.DEPTH), JSON.write(nest(JSON.DEPTH)));
        assertThrows(IllegalArgumentException.class, () -> JSON.write(nest(JSON.DEPTH + 1)));
        final var thrown = assertThrows(IllegalArgumentException.class, () -> JSON.write(nest(10_000)));
        assertEquals("JSON nesting deeper than 512 levels", thrown.getMessage());
    }

    /**
     * A sink that writes down what it is given.
     */
    private static final class Recorder implements JSON.Sink {

        private final List<String> events = new ArrayList<>();

        @Override
        public void open() {
            events.add("open");
        }

        @Override
        public void member(final String key, final Object value) {
            events.add(key + "=" + value);
        }

        @Override
        public void close() {
            events.add("close");
        }
    }
}
