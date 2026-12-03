package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Declared;
import com.libdbm.bigdata.format.arrow.internal.Decoder;
import com.libdbm.bigdata.format.arrow.internal.Encoder;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Validity bitmaps and fixed-width columns through {@link Encoder} and {@link Decoder}: each type round-trips with
 * and without nulls, the types read widened (unsigned integers and half floats) from crafted buffers, and every
 * buffer shorter than its node needs is CORRUPT.
 */
class DecoderTests {

    // The field as the writer declares it and the reader parses it back.
    static Declared declared(final Field field) {
        return ok(Malformed.capture(() -> {
            final var flat = new Flat(Messages.schema(List.of(field)));
            return Messages.schema(flat, Messages.message(flat).header()).getFirst();
        }));
    }

    // A crafted field of an Arrow code and width.
    static Declared declared(final Field field, final int code, final int width, final boolean signed) {
        return new Declared(field, code, width, -1, signed, List.of());
    }

    // The column encoded, laid out in a body as the writer lays it, and decoded.
    static Column trip(final Column column, final Field field) {
        final var encoded = Encoder.column(column, field);
        final var body = new ByteArrayOutputStream();
        final var slices = new ArrayList<Slice>();
        for (final var buffer : encoded.buffers()) {
            slices.add(Encoder.append(body, buffer, null));
        }
        return ok(decode(declared(field), encoded.nodes().getFirst(), slices, body.toByteArray()));
    }

    static Result<Column, ErrorDetails> decode(final Declared declared, final Node node, final List<Slice> slices,
            final byte[] body) {
        return Malformed.capture(() -> Decoder.column(declared, node, slices, body));
    }

    // The slices of offset and length pairs.
    static List<Slice> slices(final long... pairs) {
        final var out = new ArrayList<Slice>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.add(new Slice(pairs[i], pairs[i + 1]));
        }
        return out;
    }

    static byte[] little(final int size, final long... values) {
        final var out = ByteBuffer.allocate(values.length * size).order(ByteOrder.LITTLE_ENDIAN);
        for (final var value : values) {
            switch (size) {
                case 1 -> out.put((byte) value);
                case 2 -> out.putShort((short) value);
                case 4 -> out.putInt((int) value);
                default -> out.putLong(value);
            }
        }
        return out.array();
    }

    private static Column integers(final DataType type, final boolean nullable, final Long... values) {
        return ok(IntegerColumn.of("a", type, Arrays.asList(values), nullable));
    }

    private static Column floats(final DataType type, final boolean nullable, final Double... values) {
        return ok(FloatColumn.of("a", type, Arrays.asList(values), nullable));
    }

    private static void same(final Column expected, final Column actual) {
        assertEquals(expected.type(), actual.type());
        assertEquals(expected.size(), actual.size());
        assertEquals(expected.values(), actual.values());
        assertEquals(expected.nulls(), actual.nulls());
    }

    @Nested
    class RoundTrips {

        @Test
        void testEachIntegerWidthRoundTripsWithAndWithoutNulls() {
            for (final var type : List.of(DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64)) {
                final var low = type == DataType.INT64 ? Long.MIN_VALUE : -(1L << (type.size() * 8 - 1));
                final var high = type == DataType.INT64 ? Long.MAX_VALUE : (1L << (type.size() * 8 - 1)) - 1;
                final var full = integers(type, false, low, -1L, 0L, 1L, high);
                final var column = trip(full, Field.of("a", type, false));
                same(full, column);
                assertInstanceOf(IntegerColumn.class, column);
                assertFalse(column.nullable());
                final var holes = integers(type, true, low, null, 0L, null, high, 7L, null, 1L, 2L);
                final var nullable = trip(holes, Field.of("a", type, true));
                same(holes, nullable);
                assertTrue(nullable.nullable());
            }
        }

        @Test
        void testEachFloatWidthRoundTripsWithAndWithoutNulls() {
            for (final var type : List.of(DataType.FLOAT32, DataType.FLOAT64)) {
                final var full = floats(type, false, -1.5, 0.0, Double.NaN, Double.POSITIVE_INFINITY, 0.25);
                final var column = trip(full, Field.of("a", type, false));
                same(full, column);
                assertInstanceOf(FloatColumn.class, column);
                final var holes = floats(type, true, null, 2.5, null, -0.0, null, null, null, null, 9.0);
                same(holes, trip(holes, Field.of("a", type, true)));
            }
        }

        @Test
        void testBooleansRoundTripWithAndWithoutNulls() {
            final var full = ok(BoolColumn.of("a", List.of(true, false, true, true, false, false, true, false, true),
                    false));
            final var column = trip(full, Field.of("a", DataType.BOOLEAN, false));
            same(full, column);
            assertInstanceOf(BoolColumn.class, column);
            final var holes = ok(BoolColumn.of("a", Arrays.asList(true, null, false, null, true), true));
            same(holes, trip(holes, Field.of("a", DataType.BOOLEAN, true)));
        }

        @Test
        void testANullColumnHasNoBuffers() {
            final var column = ok(ListColumn.of("a", DataType.NULL, Arrays.asList(null, null, null)));
            final var encoded = Encoder.column(column, Field.of("a", DataType.NULL, true));
            assertEquals(List.of(new Node(3, 3)), encoded.nodes());
            assertTrue(encoded.buffers().isEmpty());
            same(column, trip(column, Field.of("a", DataType.NULL, true)));
        }

        @Test
        void testAnEmptyColumnRoundTrips() {
            final var empty = integers(DataType.INT32, true);
            same(empty, trip(empty, Field.of("a", DataType.INT32, true)));
        }

        @Test
        void testAColumnOfNullsUnderATypedFieldWritesZeros() {
            final var column = ok(ListColumn.of("a", DataType.NULL, Arrays.asList(null, null)));
            final var encoded = Encoder.column(column, Field.of("a", DataType.INT32, true));
            assertEquals(List.of(new Node(2, 2)), encoded.nodes());
            assertArrayEquals(new byte[1], encoded.buffers().getFirst());
            assertArrayEquals(new byte[8], encoded.buffers().get(1));
            same(integers(DataType.INT32, true, null, null), trip(column, Field.of("a", DataType.INT32, true)));
        }
    }

    @Nested
    class Buffers {

        @Test
        void testValidityIsALengthZeroBufferWithoutNulls() {
            final var encoded = Encoder.column(integers(DataType.INT16, true, 1L, 2L), Field.of("a", DataType.INT16,
                    true));
            assertEquals(List.of(new Node(2, 0)), encoded.nodes());
            assertEquals(0, encoded.buffers().getFirst().length);
            assertArrayEquals(little(2, 1, 2), encoded.buffers().get(1));
        }

        @Test
        void testValiditySetsABitForEachValidRow() {
            final var column = integers(DataType.INT8, true, 1L, null, 3L, 4L, 5L, 6L, 7L, 8L, null, 10L);
            final var encoded = Encoder.column(column, Field.of("a", DataType.INT8, true));
            assertEquals(List.of(new Node(10, 2)), encoded.nodes());
            assertArrayEquals(new byte[]{(byte) 0xfd, 0x02}, encoded.buffers().getFirst());
            assertArrayEquals(little(1, 1, 0, 3, 4, 5, 6, 7, 8, 0, 10), encoded.buffers().get(1));
        }

        @Test
        void testBooleansArePackedLeastSignificantBitFirst() {
            final var column = ok(BoolColumn.of("a", Arrays.asList(true, false, null, true), true));
            final var encoded = Encoder.column(column, Field.of("a", DataType.BOOLEAN, true));
            assertArrayEquals(new byte[]{0x0b}, encoded.buffers().getFirst());
            assertArrayEquals(new byte[]{0x09}, encoded.buffers().get(1));
        }

        @Test
        void testEachBufferIsPaddedTo8Bytes() {
            final var body = new ByteArrayOutputStream();
            assertEquals(new Slice(0, 3), Encoder.append(body, new byte[]{1, 2, 3}, null));
            assertEquals(new Slice(8, 0), Encoder.append(body, new byte[0], null));
            assertEquals(new Slice(8, 9), Encoder.append(body, new byte[9], null));
            assertEquals(24, body.size());
            assertArrayEquals(new byte[]{1, 2, 3, 0, 0, 0, 0, 0}, Arrays.copyOf(body.toByteArray(), 8));
        }

        @Test
        void testANonNullableFieldWithoutNullsHasNoBitmap() {
            final var body = little(4, 1, 2);
            final var column = ok(decode(declared(Field.of("a", DataType.INT32, false)), new Node(2, 0),
                    slices(0, 0, 0, 8), body));
            assertFalse(column.nullable());
            final var nullable = ok(decode(declared(Field.of("a", DataType.INT32, true)), new Node(2, 0),
                    slices(0, 0, 0, 8), body));
            assertTrue(nullable.nullable());
            assertFalse(nullable.nulls());
        }

        @Test
        void testAValidityBitPastTheLastRowIsIgnored() {
            // Validity 0b0111_1101: row 1 is null; the set bits past row 2 are not rows.
            final var body = new byte[16];
            body[0] = 0x7d;
            System.arraycopy(little(1, 5, 6, 7), 0, body, 8, 3);
            final var column = ok(decode(declared(Field.of("a", DataType.INT8, true)), new Node(3, 1),
                    slices(0, 1, 8, 3), body));
            assertEquals(Arrays.asList(5L, null, 7L), column.values());
            assertEquals(column.values(), column.slice(0, 3).values());
        }
    }

    @Nested
    class Widened {

        @Test
        void testUnsignedIntsWidenToTheNextSignedWidth() {
            final var bytes = ok(decode(declared(Field.of("a", DataType.INT16, true), Declared.INT, 8, false),
                    new Node(3, 0), slices(0, 0, 0, 3), little(1, 0, 127, 255)));
            assertEquals(DataType.INT16, bytes.type());
            assertEquals(List.of(0L, 127L, 255L), bytes.values());
            final var shorts = ok(decode(declared(Field.of("a", DataType.INT32, true), Declared.INT, 16, false),
                    new Node(2, 0), slices(0, 0, 0, 4), little(2, 1, 65535)));
            assertEquals(DataType.INT32, shorts.type());
            assertEquals(List.of(1L, 65535L), shorts.values());
            final var ints = ok(decode(declared(Field.of("a", DataType.INT64, true), Declared.INT, 32, false),
                    new Node(2, 0), slices(0, 0, 0, 8), little(4, 2, 4294967295L)));
            assertEquals(DataType.INT64, ints.type());
            assertEquals(List.of(2L, 4294967295L), ints.values());
        }

        @Test
        void testAUint64WidensToDecimal20() {
            final var body = new byte[32];
            body[0] = 0x05;
            System.arraycopy(little(8, 3, 0, -1), 0, body, 8, 24);
            final var column = ok(decode(declared(Field.decimal("a", 20, 0), Declared.INT, 64, false),
                    new Node(3, 1), slices(0, 1, 8, 24), body));
            assertEquals(DataType.DECIMAL, column.type());
            assertEquals(Arrays.asList(BigInteger.valueOf(3), null, new BigInteger("18446744073709551615")),
                    column.values());
        }

        @Test
        void testAHalfFloatWidensToFloat32() {
            // 1.0, -2.0, 65504 (the largest), infinity and a NaN, as IEEE 754 binary16.
            final var column = ok(decode(declared(Field.of("a", DataType.FLOAT32, true), Declared.FLOAT, 16, false),
                    new Node(5, 0), slices(0, 0, 0, 10), little(2, 0x3c00, 0xc000, 0x7bff, 0x7c00, 0x7e00)));
            assertEquals(DataType.FLOAT32, column.type());
            assertEquals(List.of(1.0, -2.0, 65504.0, Double.POSITIVE_INFINITY, Double.NaN), column.values());
        }

        @Test
        void testAWidenedBufferTooShortIsCorrupt() {
            failsWith(decode(declared(Field.of("a", DataType.INT64, true), Declared.INT, 32, false),
                    new Node(3, 0), slices(0, 0, 0, 8), new byte[16]), Kind.CORRUPT,
                    "Arrow record batch buffer holds 8 bytes but the field node declares 3 32-bit values (12 bytes)");
            failsWith(decode(declared(Field.of("a", DataType.FLOAT32, true), Declared.FLOAT, 16, false),
                    new Node(3, 0), slices(0, 0, 0, 4), new byte[16]), Kind.CORRUPT);
        }
    }

    @Nested
    class CraftedBuffersFailAsCorrupt {

        private final byte[] body = new byte[256];

        private void corrupt(final Field field, final int rows, final int nulls, final long... pairs) {
            failsWith(decode(declared(field), new Node(rows, nulls), slices(pairs), body), Kind.CORRUPT);
        }

        @Test
        void testAValidityBufferShorterThanTheRows() {
            // 64 rows with nulls need 8 bytes of validity; 1 is declared.
            corrupt(Field.of("a", DataType.INT64, true), 64, 3, 0, 1, 8, 64 * 8);
        }

        @Test
        void testNullsWithoutAValidityBuffer() {
            corrupt(Field.of("a", DataType.INT32, true), 4, 1, 0, 0, 0, 16);
        }

        @Test
        void testEachFixedWidthBufferTooShort() {
            for (final var type : List.of(DataType.INT8, DataType.INT16, DataType.INT32, DataType.INT64,
                    DataType.FLOAT32, DataType.FLOAT64)) {
                corrupt(Field.of("a", type, true), 16, 0, 0, 0, 0, 16L * type.size() - 1);
                ok(decode(declared(Field.of("a", type, true)), new Node(16, 0), slices(0, 0, 0, 16L * type.size()),
                        body));
            }
            failsWith(decode(declared(Field.of("a", DataType.BOOLEAN, true)), new Node(64, 0), slices(0, 0, 0, 7),
                    body), Kind.CORRUPT, "holds 7 bytes but the field node declares 8 8-bit values (8 bytes)");
        }

        @Test
        void testANodeLongerThanAColumnIsALimit() {
            failsWith(decode(declared(Field.of("a", DataType.NULL, true)), new Node(1L << 31, 1L << 31), slices(),
                    body), Kind.LIMIT, "Arrow column \"a\" holds 2147483648 values, more than a column can hold");
        }
    }
}
