package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.format.arrow.internal.Declared;
import com.libdbm.bigdata.format.arrow.internal.Encoder;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.format.arrow.DecoderTests.declared;
import static com.libdbm.bigdata.format.arrow.DecoderTests.decode;
import static com.libdbm.bigdata.format.arrow.DecoderTests.little;
import static com.libdbm.bigdata.format.arrow.DecoderTests.slices;
import static com.libdbm.bigdata.format.arrow.DecoderTests.trip;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Variable-width columns through {@link Encoder} and the decoder: STRING and BINARY with 32-bit offsets, each range
 * checked, and LargeUtf8, LargeBinary (64-bit offsets) and FixedSizeBinary read from crafted buffers.
 */
class VariableTests {

    // A body of the given parts, each at an 8-byte boundary as the writer lays them out.
    private static byte[] body(final byte[]... parts) {
        var size = 0;
        for (final var part : parts) {
            size += (part.length + 7) & ~7;
        }
        final var out = new byte[size];
        var at = 0;
        for (final var part : parts) {
            System.arraycopy(part, 0, out, at, part.length);
            at += (part.length + 7) & ~7;
        }
        return out;
    }

    private static byte[] utf8(final String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static Column strings(final String... values) {
        return ok(StringColumn.of("s", Arrays.asList(values), true));
    }

    private static Column binaries(final byte[]... values) {
        return ok(ListColumn.of("b", DataType.BINARY, Arrays.asList(values), true));
    }

    // The values of a binary column, each as a list so they compare by content.
    private static List<List<Byte>> contents(final Column column) {
        return column.values().stream().map(value -> value == null ? null : bytes((byte[]) value)).toList();
    }

    private static List<Byte> bytes(final byte[] value) {
        final var out = new Byte[value.length];
        for (var i = 0; i < value.length; i++) {
            out[i] = value[i];
        }
        return Arrays.asList(out);
    }

    @Nested
    class RoundTrips {

        @Test
        void testStringsRoundTripWithNullsAndEmptyValues() {
            final var column = strings("a", null, "", "héllo", null, "日本", "");
            final var read = trip(column, Field.of("s", DataType.STRING, true));
            assertInstanceOf(StringColumn.class, read);
            assertEquals(column.values(), read.values());
            final var full = ok(StringColumn.of("s", List.of("x", "", "yz"), false));
            assertEquals(full.values(), trip(full, Field.of("s", DataType.STRING, false)).values());
        }

        @Test
        void testBinariesRoundTripWithNullsAndEmptyValues() {
            final var column = binaries(new byte[]{1, 2}, null, new byte[0], new byte[]{-1}, null);
            final var read = trip(column, Field.of("b", DataType.BINARY, true));
            assertEquals(DataType.BINARY, read.type());
            assertEquals(contents(column), contents(read));
        }

        @Test
        void testAnEmptyStringColumnRoundTrips() {
            final var column = strings();
            final var encoded = Encoder.column(column, Field.of("s", DataType.STRING, true));
            assertArrayEquals(new byte[4], encoded.buffers().get(1));
            assertEquals(List.of(), trip(column, Field.of("s", DataType.STRING, true)).values());
        }

        @Test
        void testTheOffsetsAndDataLayout() {
            final var encoded = Encoder.column(strings("a", null, "bc"), Field.of("s", DataType.STRING, true));
            assertEquals(List.of(new Node(3, 1)), encoded.nodes());
            assertArrayEquals(new byte[]{0x05}, encoded.buffers().getFirst());
            assertArrayEquals(little(4, 0, 1, 1, 3), encoded.buffers().get(1));
            assertArrayEquals(utf8("abc"), encoded.buffers().get(2));
            final var boxed = ok(ListColumn.of("s", DataType.STRING, Arrays.asList("a", null, "bc")));
            assertArrayEquals(utf8("abc"), Encoder.column(boxed, Field.of("s", DataType.STRING, true)).buffers()
                    .get(2));
        }
    }

    @Nested
    class Offsets {

        private final Declared string = declared(Field.of("s", DataType.STRING, true));

        @Test
        void testOffsetsNeedNotStartAtZero() {
            final var body = body(little(4, 3, 5, 5, 8), utf8("xxxabzzz"));
            final var column = ok(decode(string, new Node(3, 0), slices(0, 0, 0, 16, 16, 8), body));
            assertEquals(List.of("ab", "", "zzz"), column.values());
        }

        @Test
        void testOffsetsOutOfOrderAreCorrupt() {
            final var body = body(little(4, 0, 5, 2), utf8("abcdef"));
            failsWith(decode(string, new Node(2, 0), slices(0, 0, 0, 12, 16, 6), body), Kind.CORRUPT,
                    "Arrow s: invalid byte offsets [5, 2)");
        }

        @Test
        void testANegativeOffsetIsCorrupt() {
            final var body = body(little(4, -1, 2), utf8("ab"));
            failsWith(decode(string, new Node(1, 0), slices(0, 0, 0, 8, 8, 2), body), Kind.CORRUPT,
                    "Arrow s: invalid byte offsets [-1, 2)");
        }

        @Test
        void testANullRowsOffsetsAreChecked() {
            // Every offset is checked, as Arrow's ValidateFull checks them, a null row's included.
            final var body = body(new byte[]{0x01}, little(4, 0, 2, -7), utf8("ab"));
            failsWith(decode(string, new Node(2, 1), slices(0, 1, 8, 12, 24, 2), body), Kind.CORRUPT,
                    "Arrow s: invalid byte offsets [2, -7)");
        }

        @Test
        void testAnOffsetsBufferTooShortIsCorrupt() {
            failsWith(decode(string, new Node(2, 0), slices(0, 0, 0, 8, 8, 0), new byte[16]), Kind.CORRUPT,
                    "Arrow s: offsets buffer too short");
        }

        @Test
        void testInvalidUTF8IsCorrupt() {
            final var body = body(little(4, 0, 1, 3), new byte[]{'a', (byte) 0xc3, 0x28});
            failsWith(decode(string, new Node(2, 0), slices(0, 0, 0, 12, 16, 3), body), Kind.CORRUPT,
                    "Invalid UTF-8 in an Arrow string");
            // The same bytes are a valid binary.
            ok(decode(declared(Field.of("s", DataType.BINARY, true)), new Node(2, 0), slices(0, 0, 0, 12, 16, 3),
                    body));
        }
    }

    @Nested
    class Widened {

        @Test
        void testLargeUtf8AndLargeBinaryRead() {
            final var body = body(new byte[]{0x05}, little(8, 0, 2, 2, 5), utf8("abcde"));
            final var text = ok(decode(declared(Field.of("s", DataType.STRING, true),
                    Declared.LARGE_UTF8, 0, false), new Node(3, 1), slices(0, 1, 8, 32, 40, 5), body));
            assertInstanceOf(StringColumn.class, text);
            assertEquals(Arrays.asList("ab", null, "cde"), text.values());
            final var binary = ok(decode(declared(Field.of("s", DataType.BINARY, true),
                    Declared.LARGE_BINARY, 0, false), new Node(3, 1), slices(0, 1, 8, 32, 40, 5), body));
            assertEquals(DataType.BINARY, binary.type());
            assertArrayEquals(utf8("cde"), (byte[]) binary.value(2));
            assertNull(binary.value(1));
        }

        @Test
        void testALargeOffsetPastTheDataIsCorrupt() {
            final var large = declared(Field.of("s", DataType.STRING, true), Declared.LARGE_UTF8, 0,
                    false);
            final var body = body(little(8, 0, 1L << 40), utf8("ab"));
            failsWith(decode(large, new Node(1, 0), slices(0, 0, 0, 16, 16, 2), body), Kind.CORRUPT,
                    "Arrow s: invalid byte offsets [0, 1099511627776)");
            failsWith(decode(large, new Node(1, 0), slices(0, 0, 0, 12, 16, 2), body), Kind.CORRUPT,
                    "Arrow s: offsets buffer too short");
        }

        @Test
        void testRowsSharingTheDataThroughNullRowsAreCorrupt() {
            // Each even row is the whole 4 KiB data buffer and each odd row a null whose offsets fall back to 0: 2 GiB
            // of values from a 12 MiB body, refused at the first null row.
            final var rows = (1 << 20) + 2;
            final var offsets = new long[rows + 1];
            for (var i = 1; i <= rows; i += 2) {
                offsets[i] = 4096;
            }
            final var validity = new byte[(rows + 7) >> 3];
            Arrays.fill(validity, (byte) 0x55);
            final var body = body(validity, little(8, offsets), new byte[4096]);
            final var start = (validity.length + 7) & ~7;
            final var large = declared(Field.of("s", DataType.STRING, true), Declared.LARGE_UTF8, 0,
                    false);
            failsWith(decode(large, new Node(rows, rows / 2), slices(0, validity.length, start, 8L * (rows + 1),
                    start + 8L * (rows + 1), 4096), body), Kind.CORRUPT,
                    "Arrow s: invalid byte offsets [4096, 0)");
        }

        @Test
        void testFixedSizeBinaryReadsAsBinary() {
            final var body = body(new byte[]{0x05}, new byte[]{1, 2, 3, 4, 5, 6});
            final var column = ok(decode(declared(Field.of("f", DataType.BINARY, true),
                    Declared.FIXED_BINARY, 2, false), new Node(3, 1), slices(0, 1, 8, 6), body));
            assertEquals(DataType.BINARY, column.type());
            assertArrayEquals(new byte[]{1, 2}, (byte[]) column.value(0));
            assertNull(column.value(1));
            assertArrayEquals(new byte[]{5, 6}, (byte[]) column.value(2));
            final var empty = ok(decode(declared(Field.of("f", DataType.BINARY, false),
                    Declared.FIXED_BINARY, 0, false), new Node(2, 0), slices(0, 0, 0, 0), new byte[0]));
            assertArrayEquals(new byte[0], (byte[]) empty.value(1));
        }

        @Test
        void testAFixedSizeBinaryBufferTooShortIsCorrupt() {
            failsWith(decode(declared(Field.of("f", DataType.BINARY, true), Declared.FIXED_BINARY, 4,
                    false), new Node(3, 0), slices(0, 0, 0, 8), new byte[16]), Kind.CORRUPT,
                    "Arrow record batch buffer holds 8 bytes but the field node declares 3 32-bit values (12 bytes)");
        }
    }

    @Nested
    class CraftedBuffersFailAsCorrupt {

        @Test
        void testAStringOffsetPastItsDataBuffer() {
            // Offsets [0, 100) but a 4-byte data buffer: the bytes would come from whatever follows it in the body.
            final var body = new byte[256];
            System.arraycopy(little(4, 0, 100), 0, body, 0, 8);
            failsWith(decode(declared(Field.of("s", DataType.STRING, true)), new Node(1, 0), slices(0, 0, 0, 8, 8, 4),
                    body), Kind.CORRUPT, "Arrow s: invalid byte offsets [0, 100)");
        }
    }
}
