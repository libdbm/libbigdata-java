package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.encoding.ByteReader;
import com.libdbm.bigdata.format.parquet.internal.encoding.Delta;
import com.libdbm.bigdata.format.parquet.internal.encoding.DeltaBytes;
import com.libdbm.bigdata.format.parquet.internal.encoding.DeltaLengths;
import com.libdbm.bigdata.format.parquet.internal.encoding.RLE;
import com.libdbm.bigdata.format.parquet.internal.encoding.Split;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;

/**
 * DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY and BYTE_STREAM_SPLIT: crafted headers, decoding into
 * a buffer, hostile lengths, the decoder's allocation caps, int64 extremes, the encoding half of the delta round
 * trips, and the BYTE_STREAM_SPLIT decoder; with the encoder's bytes compared to the reference bytes.
 */
class DeltaTests {

    private static final HexFormat HEX = HexFormat.of();
    private static final long PAGE = ParquetOptions.defaults().page();
    private static final long MAX = Long.MAX_VALUE;
    private static final long MIN = Long.MIN_VALUE;

    /**
     * A CORRUPT {@link Malformed}, through the boundary.
     */
    private static String corrupt(final Executable body) {
        final var error = assertThrows(Malformed.class, body);
        final var details = failsWith(Malformed.capture(() -> {
            throw error;
        }), Kind.CORRUPT);
        return details.message();
    }

    /**
     * {@code value} as an unsigned LEB128: the test file's {@code _uleb}.
     */
    private static byte[] uleb(final long value) {
        final var out = new ByteArrayOutputStream();
        var rest = value;
        while (rest >= 0x80) {
            out.write((int) ((rest & 0x7F) | 0x80));
            rest >>= 7;
        }
        out.write((int) rest);
        return out.toByteArray();
    }

    private static byte[] of(final int... values) {
        final var out = new byte[values.length];
        for (var i = 0; i < values.length; i++) {
            out[i] = (byte) values[i];
        }
        return out;
    }

    private static byte[] concat(final byte[]... parts) {
        final var out = new ByteArrayOutputStream();
        for (final var part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }

    private static byte[] filled(final int count, final int value) {
        final var out = new byte[count];
        Arrays.fill(out, (byte) value);
        return out;
    }

    private static byte[] encode(final long... values) {
        return Delta.encode(values, ParquetType.INT64);
    }

    private static long[] decode(final byte[] data, final int count) {
        return Delta.decode(data, 0, data.length, count, 64);
    }

    private static int into(final byte[] data, final int count, final long[] into, final int start, final int bits) {
        return Delta.decode(data, 0, data.length, count, into, start, bits);
    }

    /**
     * {@code values} encoded for {@code type} and decoded back by both decoders, which must agree.
     */
    private static long[] trip(final ParquetType type, final long... values) {
        final var data = Delta.encode(values, type);
        final var bits = type == ParquetType.INT32 ? 32 : 64;
        final var listed = Delta.decode(data, 0, data.length, values.length, bits);
        final var typed = new long[values.length];
        Delta.longs(data, 0, data.length, values.length, typed, 0, bits);
        assertArrayEquals(listed, typed);
        if (type == ParquetType.INT32) {
            final var ints = new int[values.length];
            Delta.ints(data, 0, data.length, values.length, ints, 0);
            assertArrayEquals(listed, Arrays.stream(ints).asLongStream().toArray());
        }
        return listed;
    }

    /**
     * A header that declares no values gives none.
     */
    // The header still carries a first value, so a one-row page whose header declares none is CORRUPT, not a made-up
    // value.
    @Test
    void testAHeaderDeclaringNoValuesGivesNone() {
        // Block of 128, 4 miniblocks, a total of 0, a first value of 5 (zigzag 10).
        final byte[] stream = {(byte) 0x80, 0x01, 0x04, 0x00, 0x0A};
        assertEquals(0, Delta.decode(new ByteReader(stream, 0, stream.length, "t"), 1, 64).length);
        assertEquals(0, Delta.decode(stream, 0, stream.length, 1, new long[1], 0, 64));
        assertEquals("DELTA_BINARY_PACKED run shorter than declared: 0 < 1",
                corrupt(() -> Delta.longs(stream, 0, stream.length, 1, new long[1], 0, 64)));
        assertEquals("DELTA_BINARY_PACKED run shorter than declared: 0 < 1",
                corrupt(() -> Delta.ints(stream, 0, stream.length, 1, new int[1], 0)));
    }

    /**
     * A truncated DELTA_BINARY_PACKED stream has one message on every path.
     */
    @Test
    void testATruncatedStreamHasOneMessageOnEveryPath() {
        // A header of 128-value blocks of four miniblocks and 129 values, the first value, a block's minimum and
        // widths of 8 bits, then 4 of the first miniblock's 32 bytes.
        final var data = concat(uleb(128), uleb(4), uleb(129), uleb(2), uleb(0), filled(4, 8), filled(4, 1));
        final var message = "Truncated DELTA_BINARY_PACKED stream: not enough bytes for bit-packed data";
        assertEquals(message, corrupt(() -> Delta.decode(data, 0, data.length, 129, 64)));
        assertEquals(message, corrupt(() -> Delta.longs(data, 0, data.length, 129, new long[129], 0, 64)));
        assertEquals(message, corrupt(() -> Delta.ints(data, 0, data.length, 129, new int[129], 0)));
    }

    @Nested
    class WriterInt64ExtremesSurviveDELTABINARYPACKED {

        @Test
        void testALoneInt64MaxRoundTrips() {
            assertArrayEquals(new long[]{MAX}, trip(ParquetType.INT64, MAX));
        }

        @Test
        void testALoneInt64MinRoundTrips() {
            assertArrayEquals(new long[]{MIN}, trip(ParquetType.INT64, MIN));
        }

        @Test
        void testADeltaSpanningTheFullInt64RangeRoundTrips() {
            assertArrayEquals(new long[]{MIN, MAX}, trip(ParquetType.INT64, MIN, MAX));
        }

        @Test
        void testValuesEitherSideOf2To62RoundTrip() {
            final var v = 1L << 62;
            assertArrayEquals(new long[]{v - 1, v, v + 1}, trip(ParquetType.INT64, v - 1, v, v + 1));
        }

        @Test
        void testADescendingInt64SequenceRoundTrips() {
            assertArrayEquals(new long[]{MAX, 0, -5}, trip(ParquetType.INT64, MAX, 0, -5));
        }

        @Test
        void testABlockWhoseSpreadExceeds2To63RoundTrips() {
            assertArrayEquals(new long[]{0, MAX, 0}, trip(ParquetType.INT64, 0, MAX, 0));
        }

        @Test
        void testAlternatingInt64ExtremesRoundTrip() {
            final var values = new long[]{MIN, MAX, MIN, MAX};
            assertArrayEquals(values, trip(ParquetType.INT64, values));
        }

        @Test
        void testASpreadOfExactly2To62RoundTrips() {
            final var v = 1L << 62;
            assertArrayEquals(new long[]{0, v, 0}, trip(ParquetType.INT64, 0, v, 0));
        }

        @Test
        void testAWideSpreadInsideALongerBlockRoundTrips() {
            final var values = LongStream.concat(LongStream.concat(LongStream.range(0, 40), LongStream.of(MAX)),
                    LongStream.range(0, 40).map(i -> -i)).toArray();
            assertArrayEquals(values, trip(ParquetType.INT64, values));
        }
    }

    /**
     * The encoding half of the file round trips; the file halves, and the two nullable cases, are in
     * {@code WriterTests}.
     */
    @Nested
    class DeltaEncoding {

        @Test
        void testAnInt32DeltaSpanningMoreThan2To31RoundTrips() {
            final var values = new long[]{-2000000000, 2000000000, -1999999999, 1999999998, -1999999997,
                    1999999996};
            assertArrayEquals(values, trip(ParquetType.INT32, values));
        }

        @Test
        void testInt32ExtremesRoundTrip() {
            final var values = new long[]{Integer.MIN_VALUE, Integer.MAX_VALUE, Integer.MIN_VALUE,
                    Integer.MAX_VALUE};
            assertArrayEquals(values, trip(ParquetType.INT32, values));
        }

        @Test
        void testAnOrdinaryInt32ColumnStillRoundTrips() {
            final var values = LongStream.range(0, 300).map(i -> i * 7919).toArray();
            assertArrayEquals(values, trip(ParquetType.INT32, values));
        }

        @Test
        void testAnInt64DeltaSpanningMoreThan2To63StillRoundTrips() {
            assertArrayEquals(new long[]{0, MAX, 0}, trip(ParquetType.INT64, 0, MAX, 0));
        }

        @Test
        void testNonNullableDeltaColumnRoundTrips() {
            final var values = LongStream.range(0, 300).map(i -> i * 7919).toArray();
            assertArrayEquals(values, trip(ParquetType.INT64, values));
        }
    }

    @Nested
    class DELTABINARYPACKEDRejectsCraftedHeaders {

        /**
         * Block size, miniblocks per block and value count (ULEB128), then the first value (zigzag ULEB128).
         */
        private static byte[] header(final long block, final long miniblocks, final long count, final byte[] rest) {
            return concat(uleb(block), uleb(miniblocks), uleb(count), of(0x00), rest);
        }

        /**
         * Both decoders reject {@code data}, with one message.
         */
        private static String rejected(final byte[] data) {
            final var message = corrupt(() -> into(data, 3, new long[3], 0, 64));
            assertEquals(message, corrupt(() -> decode(data, 3)));
            return message;
        }

        @Test
        void testMoreMiniblocksThanBytes() {
            // A 14-byte header that asked for a 1 TiB allocation.
            assertEquals("DELTA_BINARY_PACKED: invalid header (block size 1099511627776, 1099511627776 miniblocks)",
                    rejected(header(1L << 40, 1L << 40, 3, new byte[0])));
        }

        @Test
        void testBlockSizeNotAMultipleOf128() {
            assertEquals("DELTA_BINARY_PACKED: invalid header (block size 100, 4 miniblocks)",
                    rejected(header(100, 4, 3, new byte[0])));
        }

        @Test
        void testMiniblockSizeNotAMultipleOf32() {
            assertEquals("DELTA_BINARY_PACKED: invalid header (block size 128, 8 miniblocks)",
                    rejected(header(128, 8, 3, new byte[0])));
        }

        @Test
        void testABitWidthWiderThanTheType() {
            assertEquals("DELTA_BINARY_PACKED: bit width 65 exceeds the 64-bit type",
                    rejected(header(128, 4, 3, concat(of(0x00, 65, 0, 0, 0), new byte[1024]))));
        }

        @Test
        void testA32BitColumnRejectsA33BitWidth() {
            final var data = header(128, 4, 3, concat(of(0x00, 33, 0, 0, 0), new byte[1024]));
            assertEquals("DELTA_BINARY_PACKED: bit width 33 exceeds the 32-bit type",
                    corrupt(() -> into(data, 3, new long[3], 0, 32)));
        }
    }

    @Nested
    class DELTABINARYPACKEDDecodedIntoABuffer {

        private static final Map<String, long[]> SHAPES = new LinkedHashMap<>();
        private static final long[] STATE = {7};

        static {
            SHAPES.put("sorted ids", LongStream.range(0, 5000).map(i -> 1000 + i).toArray());
            SHAPES.put("timestamps", LongStream.range(0, 5000).map(i -> 1700000000000000L + i * 997 + i % 13)
                    .toArray());
            SHAPES.put("small random", LongStream.range(0, 5000).map(i -> Math.floorMod(next(), 1000)).toArray());
            SHAPES.put("wide random", LongStream.range(0, 5000).map(i -> next() >> 9).toArray());
            SHAPES.put("one value", new long[]{42});
            SHAPES.put("constant", filledLongs(3000, -5));
        }

        private static long next() {
            STATE[0] = STATE[0] * 6364136223846793005L + 1442695040888963407L;
            return STATE[0];
        }

        private static long[] filledLongs(final int count, final long value) {
            final var out = new long[count];
            Arrays.fill(out, value);
            return out;
        }

        @ParameterizedTest
        @ValueSource(strings = {"sorted ids", "timestamps", "small random", "wide random", "one value", "constant"})
        void testAgreesWithTheListDecoderOn(final String name) {
            final var values = SHAPES.get(name);
            // The generator's first values are fixed.
            assertArrayEquals(new long[]{210, 289, 596}, Arrays.copyOf(SHAPES.get("small random"), 3));
            assertArrayEquals(new long[]{-13536290885906631L, 10887348212830433L},
                    Arrays.copyOf(SHAPES.get("wide random"), 2));
            final var data = encode(values);
            final var expected = decode(data, values.length);
            final var buffer = new long[values.length + 3];
            assertEquals(values.length, into(data, values.length, buffer, 3, 64));
            assertArrayEquals(expected, Arrays.copyOfRange(buffer, 3, buffer.length));
            assertArrayEquals(values, expected);
        }

        @Test
        void testStopsAtTheCountAndStillChecksTheRest() {
            final var values = LongStream.range(0, 1000).map(i -> i * 3).toArray();
            final var data = encode(values);
            final var buffer = new long[10];
            assertEquals(10, into(data, 10, buffer, 0, 64));
            assertArrayEquals(Arrays.copyOf(values, 10), buffer);
            // The rest is still checked: half the stream is corrupt even for ten values.
            assertEquals("Truncated DELTA_BINARY_PACKED stream: no more bytes to read",
                    corrupt(() -> Delta.decode(data, 0, data.length / 2, 10, new long[10], 0, 64)));
        }

        @Test
        void testInt32ColumnsWrapIn32Bits() {
            final var values = new long[]{2147483647, -2147483648, 0, 2147483647, -1};
            final var data = Delta.encode(values, ParquetType.INT32);
            final var buffer = new long[values.length];
            into(data, values.length, buffer, 0, 32);
            assertArrayEquals(values, buffer);
        }

        @Test
        void testATruncatedStreamThrows() {
            final var values = LongStream.range(0, 1000).map(i -> next() >> 20).toArray();
            final var data = encode(values);
            assertEquals("Truncated DELTA_BINARY_PACKED stream: not enough bytes for bit-packed data", corrupt(
                    () -> Delta.decode(data, 0, data.length / 2, values.length, new long[values.length], 0, 64)));
        }
    }

    /**
     * DELTA_BINARY_PACKED at every bit width.
     */
    @Nested
    class EveryBitWidth {

        private static final long[] STATE = {99};

        private static long next() {
            STATE[0] = STATE[0] * 6364136223846793005L + 1442695040888963407L;
            return STATE[0];
        }

        private static long mask(final int width) {
            return width == 64 ? -1 : (1L << width) - 1;
        }

        /**
         * Two blocks of four 32-value miniblocks, all {@code width} bits wide; the second block stops 6 values into its
         * third miniblock. A sentinel byte follows the stream. The values come first, then the stream.
         */
        private static Map.Entry<long[], byte[]> deltas(final int width, final int bits) {
            final var total = 1 + 128 + 70;
            final long minimum = -3;
            final var values = new long[total];
            values[0] = 12345;
            final var out = new ByteArrayOutputStream();
            out.writeBytes(concat(uleb(128), uleb(4), uleb(total), uleb(12345 << 1)));
            var read = 1;
            while (read < total) {
                out.writeBytes(uleb((minimum << 1) ^ (minimum >> 63)));
                out.writeBytes(filled(4, width));
                for (var i = 0; i < 4 && read < total; i++) {
                    final var span = Math.min(total - read, 32);
                    final var packed = new long[32];
                    for (var k = 0; k < 32; k++) {
                        packed[k] = k < span ? next() & mask(width) : 0;
                    }
                    for (var k = 0; k < span; k++) {
                        final var value = values[read + k - 1] + minimum + packed[k];
                        values[read + k] = bits == 64 ? value : (int) value;
                    }
                    out.writeBytes(RLE.pack(packed, width));
                    read += span;
                }
            }
            out.write(0xAB);
            return Map.entry(values, out.toByteArray());
        }

        static Stream<Arguments> widths() {
            return Stream.of(32, 64).flatMap(bits -> IntStream.rangeClosed(0, bits)
                    .mapToObj(width -> Arguments.of(width, bits)));
        }

        @ParameterizedTest
        @MethodSource("widths")
        void testDELTABINARYPACKEDDeltasOfBitsBitType(final int width, final int bits) {
            final var deltas = deltas(width, bits);
            final var values = deltas.getKey();
            final var data = deltas.getValue();
            for (final var count : List.of(values.length, 150)) {
                final var into = new long[count + 2];
                assertEquals(count, Delta.decode(data, 0, data.length, count, into, 2, bits));
                assertArrayEquals(Arrays.copyOf(values, count), Arrays.copyOfRange(into, 2, count + 2));
                final var reader = new ByteReader(data);
                assertArrayEquals(Arrays.copyOf(values, count), Delta.decode(reader, count, bits));
                assertEquals(0xAB, reader.read());
            }
        }
    }

    @Nested
    class ParquetDecoderAllocationGuards {

        @Test
        void testDELTABINARYPACKEDWithZeroMiniblocksThrowsNoDivByZero() {
            // blockSize=128, miniblocksPerBlock=0, totalValues=10, firstValue=0
            final var data = concat(uleb(128), uleb(0), uleb(10), uleb(0));
            assertEquals("DELTA_BINARY_PACKED: invalid header (block size 128, 0 miniblocks)",
                    corrupt(() -> decode(data, 10)));
        }

        @Test
        void testDELTABINARYPACKEDWithAnAbsurdValueCountThrows() {
            final var data = concat(uleb(128), uleb(1), uleb((1L << 27) + 1), uleb(0));
            assertEquals("DELTA_BINARY_PACKED: implausible value count 134217729", corrupt(() -> decode(data, 8)));
        }

        @Test
        void testDELTABINARYPACKEDStopsAtTheRequestedCount() {
            // 12 bytes: one width-0 miniblock claiming 2^27 values, which reads no further input.
            final var data = concat(uleb(1L << 27), uleb(1), uleb(1L << 27), uleb(0), uleb(2), of(0));
            final var reader = new ByteReader(data);
            assertTimeout(Duration.ofMillis(100),
                    () -> assertArrayEquals(new long[]{0, 1, 2}, Delta.decode(reader, 3, 64)));
            assertEquals(data.length, reader.position());
            final var buffer = new long[3];
            assertTimeout(Duration.ofMillis(100), () -> assertEquals(3, into(data, 3, buffer, 0, 64)));
            assertArrayEquals(new long[]{0, 1, 2}, buffer);
        }

        @Test
        void testDELTABINARYPACKEDSkipsUnreadMiniblocksToTheStreamEnd() {
            // One 32-value miniblock of width 1 (four bytes), then a sentinel.
            final var data = concat(uleb(128), uleb(4), uleb(33), uleb(0), uleb(0), of(1, 1, 1, 1),
                    of(0xFF, 0xFF, 0xFF, 0xFF), of(0xAB));
            final var reader = new ByteReader(data);
            assertArrayEquals(new long[]{0, 1}, Delta.decode(reader, 2, 64));
            assertEquals(0xAB, reader.read());
        }
    }

    @Nested
    class DELTABYTEARRAYRejectsHostileLengths {

        private static byte[] page(final long[] prefixes, final long[] suffixes, final int body) {
            return concat(encode(prefixes), encode(suffixes), filled(body, 0x61));
        }

        private static List<byte[]> bytes(final byte[] data, final int count, final long limit) {
            return DeltaBytes.decode(data, 0, data.length, count, limit);
        }

        @Test
        void testANegativeSuffixLengthThrowsFormatException() {
            assertEquals("Delta byte array: negative length (prefix 0, suffix -1)",
                    corrupt(() -> bytes(page(new long[]{0}, new long[]{-1}, 0), 1, PAGE)));
        }

        @Test
        void testANegativePrefixLengthThrowsFormatException() {
            assertEquals("Delta byte array: negative length (prefix -1, suffix 0)",
                    corrupt(() -> bytes(page(new long[]{0, -1}, new long[]{1, 0}, 1), 2, PAGE)));
        }

        @Test
        void testASuffixPastThePageEndThrowsFormatException() {
            assertEquals("Delta byte array: suffix of 10 bytes runs past the page",
                    corrupt(() -> bytes(page(new long[]{0}, new long[]{10}, 3), 1, PAGE)));
        }

        @Test
        void testPrefixReusePastTheOutputLimitThrowsFormatException() {
            // One 100-byte value, then 19 copies of it via prefix reuse: 2000 bytes of output from about 120 bytes.
            final var prefixes = LongStream.range(0, 20).map(i -> i == 0 ? 0 : 100).toArray();
            final var suffixes = LongStream.range(0, 20).map(i -> i == 0 ? 100 : 0).toArray();
            final var data = page(prefixes, suffixes, 100);
            assertEquals(20, bytes(data, 20, PAGE).size());
            assertEquals("Delta byte array: decoded size exceeds the 1000-byte limit",
                    corrupt(() -> bytes(data, 20, 1000)));
        }

        @Test
        void testALengthArrayValuePastThePageEndThrowsFormatException() {
            final var data = concat(encode(10), of(0x61));
            assertEquals("Delta length byte array: value of 10 bytes runs past the page",
                    corrupt(() -> DeltaLengths.decode(data, 0, data.length, 1)));
        }

        @Test
        void testALengthThatOverflowsThePageOffsetThrowsFormatException() {
            // 2 + (2^63 - 16) wraps negative, which once passed the bounds check.
            final var data = concat(encode(2, 0x7FFFFFFFFFFFFFF0L), of(0x61, 0x62, 0x63));
            corrupt(() -> DeltaLengths.decode(data, 0, data.length, 2));
        }

        /**
         * The same lengths through a reader's text column, whose UTF-8 path checks each range before the boxed decode:
         * {@code at + size} wrapped there and passed.
         */
        @Test
        void testATextLengthThatOverflowsThePageOffsetIsCorrupt() {
            final var data = concat(encode(2, 0x7FFFFFFFFFFFFFF0L), of(0x61, 0x62, 0x63));
            final var element = SchemaElement.builder().name("s").type(ParquetType.BYTE_ARRAY)
                    .repetition(Repetition.REQUIRED).converted(ConvertedType.UTF8).build();
            failsWith(Chunks.read(element, data, 2, 2, ParquetOptions.defaults(), Encoding.DELTA_LENGTH_BYTE_ARRAY),
                    Kind.CORRUPT, "Delta length byte array: value of 9223372036854775792 bytes runs past the page");
        }
    }

    /**
     * The BYTE_STREAM_SPLIT decoder; reading its two fixtures is tested with the file reads.
     */
    @Nested
    class ByteStreamSplit {

        @Test
        void testAShortStreamIsAFormatException() {
            assertEquals("BYTE_STREAM_SPLIT truncated: need 16 bytes, got 15",
                    corrupt(() -> Split.doubles(new byte[15], 0, 15, 2, new double[2], 0)));
        }
    }

    /**
     * The encoder's bytes and the decoders' values and messages, compared to the reference output.
     */
    @Nested
    class AgainstTheReference {

        @Test
        void testTheEncoderWritesTheExpectedBytes() throws NoSuchAlgorithmException {
            assertEquals("8001040000", HEX.formatHex(encode()));
            assertEquals("8001040154", HEX.formatHex(encode(42)));
            assertEquals("80010402ffffffffffffffffff010100000000", HEX.formatHex(encode(MIN, MAX)));
            assertEquals("8001040300fdffffffffffffffff0140000000feffffffffffffff" + "00".repeat(248),
                    HEX.formatHex(encode(0, MAX, 0)));
            assertEquals("80010408021104000000aaaa8b" + "00".repeat(13), HEX.formatHex(encode(1, 2, 3, 4, 5, 7, 6,
                    -3)));
            assertEquals("80010406ffcfacf30e8de0a699021e00000007000000026cca4800000030c0a68c" + "00".repeat(105),
                    HEX.formatHex(Delta.encode(new long[]{-2000000000, 2000000000, -1999999999, 1999999998,
                            -1999999997, 1999999996}, ParquetType.INT32)));
            assertEquals("80010404ffffffff0f01020000000800000000000000", HEX.formatHex(Delta.encode(new long[]{
                    Integer.MIN_VALUE, Integer.MAX_VALUE, Integer.MIN_VALUE, Integer.MAX_VALUE}, ParquetType.INT32)));
            assertEquals("800104ac0200de7b00000000de7b00000000de7b00000000",
                    HEX.formatHex(encode(LongStream.range(0, 300).map(i -> i * 7919).toArray())));
            final var wide = LongStream.concat(LongStream.concat(LongStream.range(0, 40), LongStream.of(MAX)),
                    LongStream.range(0, 40).map(i -> -i)).toArray();
            assertEquals("fc6af868e033f475a90d7283e2d97865aa345cdb07808f26ce875defcbdf97e0",
                    HEX.formatHex(MessageDigest.getInstance("SHA-256").digest(encode(wide))));
        }

        @Test
        void testAValidHeaderWithMoreMiniblocksThanBytesIsCorrupt() {
            // This header passes the miniblock size check and fails only the byte count.
            final var data = concat(uleb(1L << 27), uleb(1L << 22), uleb(3), of(0, 0, 0, 0));
            assertEquals("DELTA_BINARY_PACKED: invalid header (block size 134217728, 4194304 miniblocks)",
                    corrupt(() -> decode(data, 3)));
            assertEquals("DELTA_BINARY_PACKED: invalid header (block size 134217728, 4194304 miniblocks)",
                    corrupt(() -> into(data, 3, new long[3], 0, 64)));
        }

        @Test
        void testAStreamDeclaringNoValuesYieldsNone() {
            // A header's count of 0 gives no values, and a count of 1 its one value.
            final var data = of(0x80, 0x01, 4, 0, 6);
            assertArrayEquals(new long[0], decode(data, 5));
            assertEquals(0, into(data, 5, new long[5], 0, 64));
            final var one = of(0x80, 0x01, 4, 1, 6);
            assertArrayEquals(new long[]{3}, decode(one, 5));
            assertEquals(1, into(one, 5, new long[5], 0, 64));
        }

        @Test
        void testAShortPageIsCorruptForTheTypedDecoders() {
            final var data = encode(1, 2);
            assertEquals("DELTA_BINARY_PACKED run shorter than declared: 2 < 3",
                    corrupt(() -> Delta.longs(data, 0, data.length, 3, new long[3], 0, 64)));
            assertEquals("DELTA_BINARY_PACKED run shorter than declared: 2 < 3",
                    corrupt(() -> Delta.ints(data, 0, data.length, 3, new int[3], 0)));
        }

        @Test
        void testTheByteArrayDecoders() {
            final var prefixed = concat(encode(0, 2, 1), encode(3, 1, 2), "abcdef".getBytes(StandardCharsets.UTF_8));
            assertEquals(List.of("abc", "abd", "aef"), DeltaBytes.decode(prefixed, 0, prefixed.length, 3, PAGE)
                    .stream().map(value -> new String(value, StandardCharsets.UTF_8)).toList());
            final var reuse = concat(encode(0, 5), encode(3, 0), filled(3, 0x61));
            assertEquals("Delta prefix length 5 exceeds previous value length 3",
                    corrupt(() -> DeltaBytes.decode(reuse, 0, reuse.length, 2, PAGE)));
            final var shortened = concat(encode(0), encode(1), filled(1, 0x61));
            assertEquals("Delta byte array: length stream shorter than 2 values",
                    corrupt(() -> DeltaBytes.decode(shortened, 0, shortened.length, 2, PAGE)));
            final var sized = concat(encode(1, 0, 2), of(0x61, 0x62, 0x63));
            final var values = DeltaLengths.decode(sized, 0, sized.length, 3);
            assertArrayEquals(of(0x61), values.getFirst());
            assertArrayEquals(new byte[0], values.get(1));
            assertArrayEquals(of(0x62, 0x63), values.get(2));
            final var negative = concat(encode(-1), of(0x61));
            assertEquals("Invalid negative length: -1",
                    corrupt(() -> DeltaLengths.decode(negative, 0, negative.length, 1)));
            final var few = concat(encode(1), of(0x61));
            assertEquals("Delta length byte array: length stream shorter than 2 values",
                    corrupt(() -> DeltaLengths.decode(few, 0, few.length, 2)));
            assertEquals(0, DeltaBytes.decode(new byte[0], 0, 0, 3, PAGE).size());
            assertEquals(0, DeltaLengths.decode(sized, 0, sized.length, 0).size());
        }

        @Test
        void testTheSplitDecoders() {
            final var data = new byte[24];
            for (var k = 0; k < data.length; k++) {
                data[k] = (byte) (k * 7);
            }
            assertEquals(List.of(1059722496, 1177623559, 1295524622),
                    Split.decode(ParquetType.INT32, null, data, 0, 24, 3));
            assertEquals(List.of(-7818696092510710528L, -7312314882644173817L, -6805933672777637106L),
                    Split.decode(ParquetType.INT64, null, data, 0, 24, 3));
            final var floats = List.of("7.050360289361516e+37", "-1.0306335414080418e-35", "-1.7427275041194912e-31",
                    "-2.943983638931123e-27", "-4.968747065528929e-23", "-8.37889447859504e-19").stream()
                    .map(text -> (Object) (float) Double.parseDouble(text)).toList();
            assertEquals(floats, Split.decode(ParquetType.FLOAT, null, data, 0, 24, 6));
            final var doubles = List.of("-8.821859044774095e-215", "-6.458251685553224e-181",
                    "-4.4524988696393265e-147").stream().map(text -> (Object) Double.parseDouble(text)).toList();
            assertEquals(doubles, Split.decode(ParquetType.DOUBLE, null, data, 0, 24, 3));
            final var fixed = Split.decode(ParquetType.FIXED_LEN_BYTE_ARRAY,
                    SchemaElement.builder().length(3).build(), data, 0, 24, 4);
            assertArrayEquals(of(21, 49, 77), (byte[]) fixed.get(3));

            final var ints = new int[4];
            Split.ints(data, 0, 24, 3, ints, 1);
            assertArrayEquals(new int[]{0, 1059722496, 1177623559, 1295524622}, ints);
            final var longs = new long[3];
            Split.longs(data, 0, 24, 3, longs, 0);
            assertEquals(Split.decode(ParquetType.INT64, null, data, 0, 24, 3),
                    Arrays.stream(longs).boxed().toList());
            final var single = new float[6];
            Split.floats(data, 0, 24, 6, single, 0);
            for (var i = 0; i < single.length; i++) {
                assertEquals(floats.get(i), single[i]);
            }
            final var wide = new double[3];
            Split.doubles(data, 0, 24, 3, wide, 0);
            assertEquals(doubles, Arrays.stream(wide).boxed().toList());

            assertEquals("BYTE_STREAM_SPLIT unsupported for physical type BOOLEAN",
                    corrupt(() -> Split.decode(ParquetType.BOOLEAN, null, data, 0, 24, 2)));
            assertEquals("BYTE_STREAM_SPLIT requires a type width",
                    corrupt(() -> Split.decode(ParquetType.FIXED_LEN_BYTE_ARRAY, null, data, 0, 24, 2)));
        }
    }
}
