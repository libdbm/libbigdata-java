package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Cursor;
import com.libdbm.bigdata.format.avro.internal.Sink;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The byte cursor and the byte sink: each primitive's decoding, and round trips.
 */
class CursorTests {

    private static Cursor cursor(final int... values) {
        final var bytes = new byte[values.length];
        for (var index = 0; index < values.length; index++) {
            bytes[index] = (byte) values[index];
        }
        return new Cursor(bytes);
    }

    @Nested
    class Decoder {

        @Nested
        class VarintGuards {

            @Test
            void testATruncatedVarintContinuationNoEndThrowsFormatException() {
                failsWith(Malformed.capture(() -> cursor(0x80).readLong()), Kind.CORRUPT,
                        "Truncated Avro: a varint runs past the end");
            }

            @Test
            void testAnOverLongVarintAllHighBitThrowsFormatException() {
                final var values = new int[10];
                Arrays.fill(values, 0x80);
                failsWith(Malformed.capture(() -> cursor(values).readLong()), Kind.CORRUPT,
                        "Avro varint is longer than 10 bytes");
            }

            @Test
            void testAnEmptyBufferThrowsFormatExceptionNotRangeError() {
                failsWith(Malformed.capture(() -> cursor().readLong()), Kind.CORRUPT,
                        "Truncated Avro: a varint runs past the end");
            }
        }

        @Nested
        class ScalarReaderGuards {

            @Test
            void testReadBooleanOnAnEmptyBufferThrowsFormatException() {
                failsWith(Malformed.capture(() -> cursor().readBoolean()), Kind.CORRUPT, "Truncated Avro data");
            }

            @Test
            void testReadFloatOnAShortBufferThrowsFormatException() {
                failsWith(Malformed.capture(() -> cursor(1, 2).readFloat()), Kind.CORRUPT, "Truncated Avro data");
            }

            @Test
            void testReadDoubleOnAShortBufferThrowsFormatException() {
                failsWith(Malformed.capture(() -> cursor(1, 2, 3, 4).readDouble()), Kind.CORRUPT,
                        "Truncated Avro data");
            }
        }
    }

    @Nested
    class Guards {

        @Test
        void testTruncatedBytesAreCorrupt() {
            // length 3 (zigzag 6), two bytes follow
            failsWith(Malformed.capture(() -> cursor(0x06, 1, 2).readBytes()), Kind.CORRUPT, "Truncated Avro data");
        }

        @Test
        void testANegativeLengthIsCorrupt() {
            // length -1 (zigzag 1)
            failsWith(Malformed.capture(() -> cursor(0x01, 1, 2).readBytes()), Kind.CORRUPT, "Truncated Avro data");
            failsWith(Malformed.capture(() -> cursor(0x01, 1).readString()), Kind.CORRUPT, "Truncated Avro data");
        }

        @Test
        void testAHugeLengthIsCorrupt() {
            final var sink = new Sink();
            sink.writeLong(Long.MAX_VALUE);
            failsWith(Malformed.capture(() -> new Cursor(sink.bytes()).readBytes()), Kind.CORRUPT,
                    "Truncated Avro data");
        }

        @Test
        void testTruncatedFixedIsCorrupt() {
            failsWith(Malformed.capture(() -> cursor(1, 2, 3).readFixed(4)), Kind.CORRUPT, "Truncated Avro data");
        }

        @Test
        void testInvalidUTF8IsCorrupt() {
            failsWith(Malformed.capture(() -> cursor(0x02, 0xff).readString()), Kind.CORRUPT,
                    "Invalid UTF-8 in an Avro string");
            // an encoded surrogate
            failsWith(Malformed.capture(() -> cursor(0x06, 0xed, 0xa0, 0x80).readString()), Kind.CORRUPT,
                    "Invalid UTF-8 in an Avro string");
        }

        @Test
        void testAFailedReadDoesNotMoveThePosition() {
            final var reader = cursor(1, 2);
            failsWith(Malformed.capture(reader::readFloat), Kind.CORRUPT);
            assertEquals(0, reader.position());
            assertTrue(ok(Malformed.capture(reader::readBoolean)));
        }
    }

    @Nested
    class RoundTrips {

        private static final List<Long> LONGS = List.of(0L, -1L, 1L, 63L, -64L, 64L, -65L, 8191L, -8192L, 8192L,
                (long) Integer.MAX_VALUE, (long) Integer.MIN_VALUE, 1L << 50, -(1L << 50), Long.MAX_VALUE,
                Long.MIN_VALUE);

        @Test
        void testLongsRoundTripAcrossTheZigzagBoundaries() {
            final var sink = new Sink();
            LONGS.forEach(sink::writeLong);
            final var reader = new Cursor(sink.bytes());
            for (final var value : LONGS) {
                assertEquals(value, reader.readLong());
            }
            assertTrue(reader.atEnd());
        }

        @Test
        void testLongsEncodeAsTheAvroSpecificationGives() {
            final var cases = List.of(List.of(0L, "00"), List.of(-1L, "01"), List.of(1L, "02"), List.of(-64L, "7f"),
                    List.of(64L, "8001"), List.of(Long.MAX_VALUE, "feffffffffffffffff01"),
                    List.of(Long.MIN_VALUE, "ffffffffffffffffff01"));
            for (final var item : cases) {
                final var sink = new Sink();
                sink.writeLong((Long) item.getFirst());
                assertEquals(item.get(1), HexFormat.of().formatHex(sink.bytes()), () -> "encoding of " + item);
            }
        }

        @Test
        void testBooleansRoundTrip() {
            final var sink = new Sink();
            sink.writeBoolean(true);
            sink.writeBoolean(false);
            assertArrayEquals(new byte[]{1, 0}, sink.bytes());
            final var reader = new Cursor(sink.bytes());
            assertTrue(reader.readBoolean());
            assertFalse(reader.readBoolean());
            assertTrue(cursor(7).readBoolean());
        }

        @Test
        void testFloatsRoundTripLittleEndian() {
            final var values = new float[]{0.0f, -0.0f, 1.0f, -1.5f, Float.MIN_VALUE, Float.MAX_VALUE,
                    Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, Float.NaN};
            final var sink = new Sink();
            for (final var value : values) {
                sink.writeFloat(value);
            }
            final var bytes = sink.bytes();
            assertEquals("0000803f", HexFormat.of().formatHex(bytes, 8, 12));
            final var reader = new Cursor(bytes);
            for (final var value : values) {
                assertEquals(Float.floatToRawIntBits(value), Float.floatToRawIntBits(reader.readFloat()));
            }
            assertTrue(reader.atEnd());
        }

        @Test
        void testDoublesRoundTripLittleEndian() {
            final var values = new double[]{0.0, -0.0, 1.0, -1.5, Double.MIN_VALUE, Double.MAX_VALUE,
                    Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NaN};
            final var sink = new Sink();
            for (final var value : values) {
                sink.writeDouble(value);
            }
            final var bytes = sink.bytes();
            assertEquals("000000000000f03f", HexFormat.of().formatHex(bytes, 16, 24));
            final var reader = new Cursor(bytes);
            for (final var value : values) {
                assertEquals(Double.doubleToRawLongBits(value), Double.doubleToRawLongBits(reader.readDouble()));
            }
            assertTrue(reader.atEnd());
        }

        @Test
        void testBytesFixedAndStringsRoundTrip() {
            final var sink = new Sink();
            sink.writeBytes(new byte[0]);
            sink.writeBytes(new byte[]{1, 2, (byte) 0xff});
            sink.writeFixed(new byte[]{9, 8});
            sink.writeString("");
            sink.writeString("héllo 世界 😀");
            final var reader = new Cursor(sink.bytes());
            assertArrayEquals(new byte[0], reader.readBytes());
            assertArrayEquals(new byte[]{1, 2, (byte) 0xff}, reader.readBytes());
            assertEquals(5, reader.position());
            assertArrayEquals(new byte[]{9, 8}, reader.readFixed(2));
            assertEquals("", reader.readString());
            assertEquals("héllo 世界 😀", reader.readString());
            assertTrue(reader.atEnd());
        }
    }
}
