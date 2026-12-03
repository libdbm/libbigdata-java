package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.encoding.ByteReader;
import com.libdbm.bigdata.format.parquet.internal.encoding.Decoder;
import com.libdbm.bigdata.format.parquet.internal.encoding.Dictionary;
import com.libdbm.bigdata.format.parquet.internal.encoding.Plain;
import com.libdbm.bigdata.format.parquet.internal.encoding.RLE;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.DataPageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PLAIN, the RLE/bit-packed hybrid and dictionaries: a truncated ULEB128, deprecated BIT_PACKED levels, a truncated
 * PLAIN page, dictionary indices and definition levels decoded into a buffer, the decoder's allocation caps and a
 * negative PLAIN BYTE_ARRAY length, with every physical type's PLAIN decode and round trips of the encoder.
 */
class EncodingTests {

    private static final HexFormat HEX = HexFormat.of();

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

    private static byte[] int32(final int value) {
        return of(value, value >> 8, value >> 16, value >> 24);
    }

    /**
     * Runs of equal values mixed with noise.
     */
    private static int[] values(final int count, final long max, final int seed, final int longest) {
        final var state = new long[]{seed};
        final var out = new ArrayList<Integer>();
        while (out.size() < count) {
            final var value = next(state) % (max + 1);
            final var run = next(state) % 3 == 0 ? next(state) % longest : 1;
            for (var i = 0; i < run && out.size() < count; i++) {
                out.add((int) (run == 1 ? next(state) % (max + 1) : value));
            }
        }
        return out.stream().mapToInt(Integer::intValue).toArray();
    }

    private static long next(final long[] state) {
        state[0] = (state[0] * 1103515245 + 12345) & 0x7fffffff;
        return state[0];
    }

    private static int[] decode(final byte[] data, final int width, final int bound) {
        return RLE.decode(data, 0, data.length, width, bound);
    }

    @Nested
    class Resilience {

        /**
         * A core check of column statistics kept among the Parquet ones.
         */
        @Nested
        class NativeSqrtStddev12 {

            @Test
            void testNumericColumnStatsStddevIsCorrect() {
                final var column = IntegerColumn.of("v", DataType.INT64, List.of(2L, 4L, 4L, 4L, 5L, 5L, 7L, 9L),
                        false).value();
                // The population variance is 4, so the deviation is 2.
                assertEquals(2.0, column.stats().orElseThrow().deviation(), 1e-9);
            }
        }

        @Nested
        class TruncatedULEB128 {

            @Test
            void testAVarintRunningOffTheEndThrows() {
                // 0x80 = "more bytes follow", then nothing.
                assertTrue(corrupt(() -> new ByteReader(of(0x80)).varint()).contains("varint"));
            }

            @Test
            void testACompleteVarintStillReads() {
                // 0xAC 0x02 = 300.
                assertEquals(300L, new ByteReader(of(0xAC, 0x02)).varint());
            }

            @Test
            void testASingleByteVarintStillReads() {
                assertEquals(127L, new ByteReader(of(0x7F)).varint());
            }
        }

        /**
         * The level-encoding check; the page itself is tested in {@code PageTests}.
         */
        @Nested
        class DeprecatedBITPACKEDLevels {

            @Test
            void testABITPACKEDDefinitionLevelIsRejectedNotSkipped() {
                final var message = corrupt(() -> RLE.require("definition", RLE.width(1), Encoding.BIT_PACKED));
                assertTrue(message.contains("definition-level encoding"), message);
                assertEquals("Unsupported definition-level encoding BIT_PACKED: only RLE is supported (BIT_PACKED"
                        + " levels were deprecated before Parquet 1.0). Reading past them would decode the level"
                        + " bytes as values.", message);
            }

            @Test
            void testAnRLEDefinitionLevelIsStillAccepted() {
                assertDoesNotThrow(() -> RLE.require("definition", RLE.width(1), Encoding.RLE));
                // A width of 0 writes no section, so its encoding is never checked.
                assertDoesNotThrow(() -> RLE.require("repetition", RLE.width(0), Encoding.BIT_PACKED));
            }
        }

        @Nested
        class PLAINTypedDecodeRejectsATruncatedPage {

            @Test
            void testShortBufferThrowsFormatExceptionNotARawRangeError() {
                // 10 int32 values need 40 bytes; supply only 8.
                assertEquals("Truncated PLAIN page: 10 values need 40 bytes, have 8",
                        corrupt(() -> Plain.ints(new byte[8], 0, 8, 10, new int[10], 0)));
            }

            @Test
            void testAFullBufferStillDecodes() {
                final var out = new int[2];
                Plain.ints(concat(int32(7), int32(9)), 0, 8, 2, out, 0);
                assertArrayEquals(new int[]{7, 9}, out);
            }
        }
    }

    @Nested
    class DictionaryIndicesDecodedIntoABuffer {

        @ParameterizedTest
        @ValueSource(ints = {1, 2, 7, 8, 9, 13, 17, 24, 31})
        void testAgreesWithTheListDecoderAtWidth(final int width) {
            for (final var count : new int[]{1, 8, 9, 1000, 4099}) {
                final var expected = values(count, (1L << width) - 1, count + width, 100);
                final var data = RLE.encode(expected, width);
                final var into = new int[count];
                assertEquals(count, RLE.decode(data, 0, data.length, width, count, into));
                assertArrayEquals(expected, into, "count " + count);
                assertArrayEquals(expected, decode(data, width, count), "count " + count);
            }
        }

        @Test
        void testAFinalRunIsCutAtTheCount() {
            final var data = concat(uleb((1L << 27) << 1), of(0x02));
            final var into = new int[3];
            assertEquals(3, RLE.decode(data, 0, data.length, 2, 3, into));
            assertArrayEquals(new int[]{2, 2, 2}, into);
        }

        @Test
        void testATruncatedBitPackedRunThrows() {
            final var data = of(0x03, 0xFF);
            corrupt(() -> RLE.decode(data, 0, data.length, 9, 8, new int[8]));
        }
    }

    @Nested
    class DefinitionLevelsDecodedIntoABuffer {

        @ParameterizedTest
        @ValueSource(ints = {1, 2, 3, 7})
        void testAgreesWithTheListDecoderAtMaxLevel(final int max) {
            final var width = RLE.width(max);
            for (final var count : new int[]{1, 7, 8, 9, 1000, 4099}) {
                final var expected = values(count, max, count * 31 + max, 200);
                final var data = RLE.encode(expected, width);
                final var into = new byte[count];
                final var decoded = RLE.levels(data, 0, data.length, width, count, into, max);
                assertEquals(count, decoded.decoded());
                final var levels = new int[count];
                for (var i = 0; i < count; i++) {
                    levels[i] = into[i];
                }
                assertArrayEquals(expected, levels, "count " + count);
                assertEquals(Arrays.stream(expected).filter(level -> level == max).count(), decoded.present());
            }
        }

        @Test
        void testStopsAtTheCountInsideAPaddedBitPackedBlock() {
            // 256 one-bit levels of 1 in one bit-packed run; only 16 are wanted.
            final var data = concat(of(0x41), filled(32, 0xFF));
            final var decoded = RLE.levels(data, 0, data.length, 1, 16, new byte[16], 1);
            assertEquals(new RLE.Decoded(16, 16), decoded);
        }

        @Test
        void testAnRLERunPastTheCountBoundThrows() {
            final var data = concat(uleb(5000 << 1), of(0x01));
            assertEquals("RLE run length 5000 exceeds page value bound 18",
                    corrupt(() -> RLE.levels(data, 0, data.length, 1, 10, new byte[10], 1)));
        }

        @Test
        void testATruncatedBitPackedRunThrows() {
            // Claims 8 values at width 3 (3 bytes) but carries one.
            final var data = of(0x03, 0xFF);
            corrupt(() -> RLE.levels(data, 0, data.length, 3, 8, new byte[8], 7));
        }

        @Test
        void testShortDataReportsHowManyLevelsItHeld() {
            final var data = concat(uleb(3 << 1), of(0x01));
            assertEquals(new RLE.Decoded(3, 3), RLE.levels(data, 0, data.length, 1, 10, new byte[10], 1));
        }
    }

    /**
     * The decoding of corrupt pages.
     */
    @Nested
    class CorruptPages {

        @Test
        void testBytesAfterThePagesLastRepetitionLevelAreIgnored() {
            // Records [1, 2] and [3]; after the levels, the header of an RLE run of 32767 values and its value.
            final var repetitions = concat(RLE.encode(new int[]{0, 1, 0}, 1), of(0xFE, 0xFF, 0x03, 0x01));
            final var definitions = RLE.encode(new int[]{1, 1, 1}, 1);
            final var data = concat(int32(repetitions.length), repetitions, int32(definitions.length), definitions,
                    int32(1), int32(2), int32(3));
            final var header = new PageHeader(PageType.DATA_PAGE, data.length, data.length, null,
                    new DataPageHeader(3, Encoding.PLAIN, Encoding.RLE, Encoding.RLE, null), null, null);
            final var body = new Decoder(ParquetType.INT32, null, 1, 1, false).body(header, data);
            assertArrayEquals(new int[]{0, 1, 0}, body.repetitions());
            assertArrayEquals(new int[]{1, 1, 1}, body.definitions());
        }

        @Test
        void testABooleanRLERunPastItsDeclaredLengthIsCorrupt() {
            // The length covers the header of a bit-packed group of 8; its byte lies past it, within the page.
            final var data = concat(int32(1), of(0x03, 0xB5));
            corrupt(() -> RLE.booleans(data, 0, data.length, 8));
            corrupt(() -> RLE.booleans(data, 0, data.length, 8, new byte[8], 0));
        }
    }

    @Nested
    class ParquetDecoderAllocationGuards {

        @Test
        void testRLERunLengthPastMaxPageValuesThrowsNotAGiantAlloc() {
            // bitWidth 0, one RLE run claiming 2000 zeros; the cap (maxValues 10 + slack) is far below.
            assertEquals("RLE run length 2000 exceeds page value bound 18",
                    corrupt(() -> decode(uleb(2000 << 1), 0, 10)));
        }

        @Test
        void testARunWithinBoundsStillDecodes() {
            assertEquals(5, decode(uleb(5 << 1), 0, 16).length);
        }

        @Test
        void testABitPackedRunOverMaxValuesPlus8DecodesDuckDBBlockPadding() {
            // Two bit-packed runs of 32 groups of 8 one-bit values: 512 values, far over maxValues(16)+8.
            final var run = concat(of(0x41), filled(32, 0xFF));
            final var decoded = decode(concat(run, run), 1, 16);
            assertEquals(512, decoded.length);
            assertTrue(Arrays.stream(decoded).allMatch(value -> value == 1));
        }

        @Test
        void testDictionaryIndicesStopAtTheRequestedCount() {
            // bit width 1, then one RLE run of 2^27 copies of index 0: 7 bytes.
            final var data = concat(of(1), uleb((1L << 27) << 1), of(0x00));
            assertTimeout(Duration.ofMillis(100),
                    () -> assertArrayEquals(new int[]{0}, Dictionary.indices(data, 0, data.length, 1)));
        }

        @Test
        void testAnOverrunningFinalRunIsCutAtTheCount() {
            final var data = concat(of(1), uleb(10 << 1), of(0x01));
            assertArrayEquals(new int[]{1, 1, 1}, Dictionary.indices(data, 0, data.length, 3));
        }

        @Test
        void testABitPackedRunIsCutAtTheCount() {
            // 8 one-bit values 0b10110101, limit 5.
            final var data = of(0x03, 0xB5);
            assertArrayEquals(new int[]{1, 0, 1, 0, 1}, RLE.decode(data, 0, data.length, 1, false, -1, 5));
        }

        @Test
        void testBooleanRLEStopsAtTheRequestedCount() {
            // 4-byte length prefix, then one RLE run of 2^27 trues.
            final var run = concat(uleb((1L << 27) << 1), of(0x01));
            final var data = concat(int32(run.length), run);
            assertTimeout(Duration.ofMillis(100),
                    () -> assertArrayEquals(new boolean[]{true, true}, RLE.booleans(data, 0, data.length, 2)));
        }

        @Test
        void testAnRLERunBitWidthAtLeast1PastMaxValuesStillThrows() {
            final var data = concat(uleb(5000 << 1), of(0x01));
            corrupt(() -> decode(data, 1, 10));
        }

        @Test
        void testATruncatedRLEBitPackedByteReaderThrowsFormatException() {
            assertEquals("Truncated Parquet stream: no more bytes to read",
                    corrupt(() -> new ByteReader(new byte[0]).read()));
            assertEquals("Truncated Parquet stream: need 5 bytes at 0, only 2 left",
                    corrupt(() -> new ByteReader(new byte[2]).bytes(5)));
        }

        @Test
        void testAValueEncodingOfAnotherPhysicalTypeThrows() {
            // Each once decoded values of the wrong type: integers in a string column, booleans in an int column,
            // byte arrays in an int column.
            final var cases = List.of(Map.entry(ParquetType.BYTE_ARRAY, Encoding.DELTA_BINARY_PACKED),
                    Map.entry(ParquetType.INT32, Encoding.RLE),
                    Map.entry(ParquetType.INT64, Encoding.DELTA_LENGTH_BYTE_ARRAY),
                    Map.entry(ParquetType.DOUBLE, Encoding.DELTA_BYTE_ARRAY));
            for (final var entry : cases) {
                final var decoder = new Decoder(entry.getKey(), null, 0, 0, false);
                final var header = new PageHeader(PageType.DATA_PAGE, 8, 8, null,
                        new DataPageHeader(1, entry.getValue(), Encoding.RLE, Encoding.RLE, null), null, null);
                final var message = corrupt(() -> decoder.body(header, new byte[8]));
                assertTrue(message.contains("page encoded as"), entry + ": " + message);
            }
        }

        @Test
        void testAStringPageEncodedAsDELTABINARYPACKEDIsCorruptOnReadAndBatches() {
            final var location = Location.file(Chunks.root().resolve("hostile/parquet_delta_on_strings.parquet")
                    .toString());
            final var reader = new ParquetReader(ParquetOptions.defaults());
            // Its footer also holds more chunks than columns, which is checked first; the page check is the test
            // above.
            final var message = "Parquet row group has 4 column chunks for 3 columns";
            failsWith(reader.read(new LocalStorage(), location, ScanOptions.defaults()), Kind.CORRUPT, message);
            final var batches = reader.batches(new LocalStorage(), location, 1024, ScanOptions.defaults()).toList();
            failsWith(batches.getLast(), Kind.CORRUPT, message);
        }
    }

    @Nested
    class PLAINBYTEARRAYRejectsANegativeLength {

        private static byte[] page(final int length) {
            return concat(int32(length), new byte[8]);
        }

        private static List<Object> plain(final byte[] data, final boolean tolerant) {
            return Plain.decode(ParquetType.BYTE_ARRAY, null, tolerant, data, 0, data.length, 1);
        }

        @Test
        void testMinus1ThrowsAFormatExceptionNotARangeError() {
            assertEquals("Invalid PLAIN BYTE_ARRAY length -1 at byte 0: a length prefix cannot be negative",
                    corrupt(() -> plain(page(-1), false)));
        }

        @Test
        void testInt32MinThrowsAFormatException() {
            corrupt(() -> plain(page(Integer.MIN_VALUE), false));
        }

        @Test
        void testATolerantDecoderAlsoRefusesItItIsCorruptionNotTruncation() {
            corrupt(() -> plain(page(-1), true));
        }

        @Test
        void testAZeroLengthValueStillDecodes() {
            assertArrayEquals(new byte[0], (byte[]) plain(page(0), false).getFirst());
        }

        @Test
        void testAValidLengthStillDecodes() {
            assertArrayEquals(of(1, 2, 3), (byte[]) plain(concat(int32(3), of(1, 2, 3)), false).getFirst());
        }

        @Test
        void testADictionaryIndexBitWidthOver32IsCorrupt() {
            final var data = of(64, 0, 0);
            assertEquals("Corrupt dictionary page: index bit width 64 exceeds 32",
                    corrupt(() -> Dictionary.indices(data, 0, data.length, 1)));
            corrupt(() -> Dictionary.indices(data, 0, data.length, 1, new int[1]));
        }
    }

    /**
     * Every physical type's PLAIN decode, typed and boxed, with its values and messages.
     */
    @Nested
    class PlainValues {

        private static List<Object> plain(final ParquetType type, final SchemaElement schema, final byte[] data,
                final int count) {
            return Plain.decode(type, schema, false, data, 0, data.length, count);
        }

        @Test
        void testEachFixedWidthTypeDecodes() {
            final var ints = concat(int32(-2), int32(Integer.MAX_VALUE));
            assertEquals(List.of(-2, Integer.MAX_VALUE), plain(ParquetType.INT32, null, ints, 2));
            final var longs = HEX.parseHex("feffffffffffffff" + "0000000000000080");
            assertEquals(List.of(-2L, Long.MIN_VALUE), plain(ParquetType.INT64, null, longs, 2));
            final var floats = concat(int32(Float.floatToIntBits(1.5f)), int32(Float.floatToIntBits(-0.25f)));
            assertEquals(List.of(1.5f, -0.25f), plain(ParquetType.FLOAT, null, floats, 2));
            final var doubles = HEX.parseHex("000000000000f83f" + "000000000000f0ff");
            assertEquals(List.of(1.5, Double.NEGATIVE_INFINITY), plain(ParquetType.DOUBLE, null, doubles, 2));
            assertEquals(List.of(true, false, true), plain(ParquetType.BOOLEAN, null, of(0x05), 3));
        }

        @Test
        void testTheTypedDecodersMatchTheBoxedOne() {
            final var data = HEX.parseHex("ff000000000000f83f0100000000000080");
            final var ints = new int[5];
            Plain.ints(data, 1, 16, 4, ints, 1);
            assertArrayEquals(new int[]{0, 0, 0x3ff80000, 1, 0x80000000}, ints);
            final var longs = new long[2];
            Plain.longs(data, 1, 16, 2, longs, 0);
            assertArrayEquals(new long[]{0x3ff8000000000000L, 0x8000000000000001L}, longs);
            final var doubles = new double[1];
            Plain.doubles(data, 1, 8, 1, doubles, 0);
            assertArrayEquals(new double[]{1.5}, doubles);
            final var floats = new float[1];
            Plain.floats(int32(Float.floatToIntBits(2.5f)), 0, 4, 1, floats, 0);
            assertArrayEquals(new float[]{2.5f}, floats);
            final var booleans = new byte[10];
            Plain.booleans(of(0x05, 0x02), 0, 2, 10, booleans, 0);
            assertArrayEquals(of(1, 0, 1, 0, 0, 0, 0, 0, 0, 1), booleans);
        }

        @Test
        void testATypedDecodeOfAShortPageIsCorrupt() {
            assertEquals("Truncated PLAIN page: 3 values need 24 bytes, have 16",
                    corrupt(() -> Plain.longs(new byte[16], 0, 16, 3, new long[3], 0)));
            corrupt(() -> Plain.floats(new byte[3], 0, 3, 1, new float[1], 0));
            corrupt(() -> Plain.doubles(new byte[7], 0, 7, 1, new double[1], 0));
            assertEquals("Truncated PLAIN page: 9 booleans need 2 bytes, have 1",
                    corrupt(() -> Plain.booleans(new byte[1], 0, 1, 9, new byte[9], 0)));
            // A count whose byte size overflows an int is still short.
            corrupt(() -> Plain.longs(new byte[16], 0, 16, Integer.MAX_VALUE, new long[1], 0));
        }

        @Test
        void testAShortPageIsCorruptUnlessTolerant() {
            assertEquals("Truncated page: expected 2 values but ran out of data at 1",
                    corrupt(() -> plain(ParquetType.INT32, null, new byte[6], 2)));
            assertEquals(List.of(0), Plain.decode(ParquetType.INT32, null, true, new byte[6], 0, 6, 2));
            corrupt(() -> plain(ParquetType.BOOLEAN, null, of(0xFF), 9));
            assertEquals(8, Plain.decode(ParquetType.BOOLEAN, null, true, of(0xFF), 0, 1, 9).size());
            corrupt(() -> plain(ParquetType.BYTE_ARRAY, null, concat(int32(5), of(1, 2)), 1));
            corrupt(() -> plain(ParquetType.INT96, null, new byte[11], 1));
        }

        @Test
        void testINT96AndFixedLengthByteArraysAreTheirBytes() {
            final var data = HEX.parseHex("0102030405060708090a0b0c0d0e0f10111213");
            final var int96 = plain(ParquetType.INT96, null, data, 1);
            assertArrayEquals(Arrays.copyOf(data, 12), (byte[]) int96.getFirst());
            final var schema = SchemaElement.builder().length(3).build();
            final var fixed = plain(ParquetType.FIXED_LEN_BYTE_ARRAY, schema, data, 6);
            assertEquals(6, fixed.size());
            assertArrayEquals(of(0x10, 0x11, 0x12), (byte[]) fixed.get(5));
            assertEquals("Fixed length byte array requires type_length in schema",
                    corrupt(() -> plain(ParquetType.FIXED_LEN_BYTE_ARRAY, null, data, 1)));
            corrupt(() -> plain(ParquetType.FIXED_LEN_BYTE_ARRAY, SchemaElement.builder().length(0).build(), data,
                    1));
        }

        @Test
        void testTextByteArraysAreStrings() {
            final var data = concat(int32(2), of('h', 'i'), int32(1), of(0xFF));
            final var utf8 = SchemaElement.builder().converted(ConvertedType.UTF8).build();
            assertEquals(List.of("hi", "�"), plain(ParquetType.BYTE_ARRAY, utf8, data, 2));
            for (final var schema : List.of(SchemaElement.builder().converted(ConvertedType.JSON).build(),
                    SchemaElement.builder().converted(ConvertedType.ENUM).build(),
                    SchemaElement.builder().logical(Tag.STRING).build(),
                    SchemaElement.builder().logical(Tag.JSON).build(),
                    SchemaElement.builder().logical(Tag.ENUM).build())) {
                assertTrue(Plain.text(schema), schema::toString);
            }
            assertTrue(!Plain.text(null) && !Plain.text(SchemaElement.builder().logical(Tag.BSON).build()));
            assertArrayEquals(of('h', 'i'), (byte[]) plain(ParquetType.BYTE_ARRAY, null, data, 1).getFirst());
        }
    }

    @Nested
    class Dictionaries {

        @Test
        void testIndicesSelectTheDictionarysValues() {
            final var dictionary = new Dictionary(ParquetType.INT64, null,
                    HEX.parseHex("0a00000000000000" + "1400000000000000" + "1e00000000000000"), 0, 24, 3);
            // Width 2: an RLE run of three 2s, then one bit-packed group of 0, 1, 2, 0, 1, 2, 0, 1.
            final var page = concat(of(2), RLE.encode(new int[]{2, 2, 2}, 2), of(0x03), RLE.pack(
                    new long[]{0, 1, 2, 0, 1, 2, 0, 1}, 2));
            final var out = new long[12];
            dictionary.longs(page, 0, page.length, 11, out, 1);
            assertArrayEquals(new long[]{0, 30, 30, 30, 10, 20, 30, 10, 20, 30, 10, 20}, out);
            assertEquals(List.of(30L, 30L, 30L, 10L), dictionary.decode(page, 0, page.length, 4));
        }

        @Test
        void testEachNumericTypeGathersIntoItsBuffer() {
            final var page = of(1, 0x03, 0b10);
            final var ints = new Dictionary(ParquetType.INT32, null, concat(int32(-1), int32(7)), 0, 8, 2);
            final var intOut = new int[2];
            ints.ints(page, 0, page.length, 2, intOut, 0);
            assertArrayEquals(new int[]{-1, 7}, intOut);
            final var floatData = concat(int32(Float.floatToIntBits(0.5f)), int32(Float.floatToIntBits(4f)));
            final var floats = new Dictionary(ParquetType.FLOAT, null, floatData, 0, 8, 2);
            final var floatOut = new float[2];
            floats.floats(page, 0, page.length, 2, floatOut, 0);
            assertArrayEquals(new float[]{0.5f, 4f}, floatOut);
            final var doubles = new Dictionary(ParquetType.DOUBLE, null,
                    HEX.parseHex("000000000000f83f" + "0000000000000000"), 0, 16, 2);
            final var doubleOut = new double[2];
            doubles.doubles(page, 0, page.length, 2, doubleOut, 0);
            assertArrayEquals(new double[]{1.5, 0.0}, doubleOut);
            assertThrows(IllegalStateException.class, () -> ints.longs(page, 0, page.length, 2, new long[2], 0));
        }

        @Test
        void testABinaryDictionaryDecodesItsValues() {
            final var text = SchemaElement.builder().logical(Tag.STRING).build();
            final var data = concat(int32(1), of('a'), int32(2), of('b', 'c'));
            final var dictionary = new Dictionary(ParquetType.BYTE_ARRAY, text, data, 0, data.length, 2);
            assertEquals(List.of("a", "bc"), dictionary.values());
            final var page = concat(of(1), uleb(2 << 1), of(1));
            assertEquals(List.of("bc", "bc"), dictionary.decode(page, 0, page.length, 5));
        }

        @Test
        void testABadIndexOrAShortRunIsCorrupt() {
            final var dictionary = new Dictionary(ParquetType.INT32, null, int32(5), 0, 4, 1);
            final var page = concat(of(2), uleb(4 << 1), of(3));
            assertEquals("Dictionary index out of bounds: 3",
                    corrupt(() -> dictionary.ints(page, 0, page.length, 4, new int[4], 0)));
            corrupt(() -> dictionary.decode(page, 0, page.length, 4));
            final var zero = concat(of(1), uleb(2 << 1), of(0));
            assertEquals("Dictionary index run shorter than declared: 2 < 3",
                    corrupt(() -> dictionary.ints(zero, 0, zero.length, 3, new int[3], 0)));
            assertEquals(0, Dictionary.indices(new byte[0], 0, 0, 3, new int[3]));
            assertEquals(0, Dictionary.indices(new byte[0], 0, 0, 3).length);
        }

        @Test
        void testADictionaryPageShorterThanItsCountIsCorrupt() {
            corrupt(() -> new Dictionary(ParquetType.INT32, null, int32(5), 0, 4, 2));
        }
    }

    @Nested
    class Hybrid {

        @Test
        void testTheEncoderWritesTheExpectedBytes() {
            assertEquals("120103e4e402030202",
                    HEX.formatHex(RLE.encode(new int[]{1, 1, 1, 1, 1, 1, 1, 1, 1, 0, 1, 2, 3, 0, 1, 2, 3, 3, 2}, 2)));
            assertEquals("102c01020500", HEX.formatHex(RLE.encode(new int[]{300, 300, 300, 300, 300, 300, 300, 300,
                    5}, 9)));
            final var cycle = new int[1030];
            for (var i = 0; i < cycle.length; i++) {
                cycle[i] = i % 3;
            }
            // One bit-packed run of 128 groups, then the six left over as RLE runs of one.
            assertEquals("8102" + "244992".repeat(85) + "24" + "020102020200020102020200",
                    HEX.formatHex(RLE.encode(cycle, 2)));
            assertEquals(0, RLE.encode(new int[0], 3).length);
        }

        @Test
        void testPackReadsEachValueAsUnsigned() {
            assertEquals("ffffffffffffffff0100000000000000ffffffffffffff7f",
                    HEX.formatHex(RLE.pack(new long[]{-1, 1, Long.MAX_VALUE}, 64)));
            assertEquals(0, RLE.pack(new long[]{1, 2}, 0).length);
            final var reader = new ByteReader(RLE.pack(new long[]{-1, 5, 0x123456789L}, 64));
            assertArrayEquals(new long[]{-1, 5, 0x123456789L}, reader.packed(3, 64));
            assertEquals(24, reader.position());
        }

        @ParameterizedTest
        @ValueSource(ints = {0, 1, 3, 8, 12, 20, 32})
        void testEncodeRoundTripsAtWidth(final int width) {
            final var max = (1L << width) - 1;
            for (final var count : new int[]{1, 7, 8, 9, 1000, 1030, 5000}) {
                final var expected = values(count, max, count + width, 50);
                final var data = RLE.encode(expected, width);
                assertArrayEquals(expected, decode(data, width, count), "count " + count);
                final var into = new int[count];
                assertEquals(count, RLE.decode(data, 0, data.length, width, count, into));
                assertArrayEquals(expected, into, "count " + count);
            }
        }

        @Test
        void testAWidth32ValueKeepsItsSigned32Bits() {
            // The value is 4294967295; an int holds its 32 bits as -1.
            assertArrayEquals(new int[]{-1}, decode(of(0x02, 0xff, 0xff, 0xff, 0xff), 32, -1));
        }

        @Test
        void testALengthPrefixBoundsTheStream() {
            // A 2-byte stream (an RLE run of three 1s) followed by bytes the prefix excludes.
            final var data = concat(int32(2), of(0x06, 0x01), of(0x06, 0x00));
            assertArrayEquals(new int[]{1, 1, 1}, RLE.decode(data, 0, data.length, 1, true, -1, -1));
            corrupt(() -> RLE.decode(of(1, 0), 0, 2, 1, true, -1, -1));
        }

        @Test
        void testTheBooleanBufferDecodeChecksItsPrefixAndCount() {
            final var run = concat(uleb(3 << 1), of(0x01));
            final var out = new byte[4];
            RLE.booleans(concat(int32(run.length), run), 0, 4 + run.length, 3, out, 1);
            assertArrayEquals(of(0, 1, 1, 1), out);
            assertEquals("RLE boolean run of 9 bytes overruns its 6-byte page",
                    corrupt(() -> RLE.booleans(concat(int32(9), run), 0, 6, 3, new byte[3], 0)));
            assertEquals("RLE boolean run of -1 bytes overruns its 2-byte page",
                    corrupt(() -> RLE.booleans(of(0, 0), 0, 2, 1, new byte[1], 0)));
            assertEquals("RLE boolean run shorter than declared: 3 < 4",
                    corrupt(() -> RLE.booleans(concat(int32(run.length), run), 0, 6, 4, new byte[4], 0)));
        }

        @Test
        void testABadWidthOrHeaderIsCorrupt() {
            assertEquals("Invalid bit width: 33", corrupt(() -> RLE.decode(new byte[1], 0, 1, 33, 1, new int[1])));
            assertThrows(IllegalArgumentException.class, () -> decode(new byte[1], 33, -1));
            assertThrows(IllegalArgumentException.class, () -> RLE.levels(new byte[1], 0, 1, 9, 1, new byte[1], 1));
            assertTrue(corrupt(() -> decode(of(0x80), 1, -1)).contains("varint"));
            assertEquals("RLE/bit-packed stream varint is longer than 5 bytes",
                    corrupt(() -> decode(of(0x80, 0x80, 0x80, 0x80, 0x80, 0x01), 1, -1)));
            // A bit-packed run at the absolute bound.
            final var huge = concat(uleb(((1L << 24) + 1) << 1 | 1), new byte[16]);
            corrupt(() -> RLE.decode(huge, 0, huge.length, 1, 1, new int[1]));
            corrupt(() -> RLE.levels(huge, 0, huge.length, 1, 1, new byte[1], 1));
            corrupt(() -> decode(huge, 1, -1));
        }

        @Test
        void testTheLevelWidthIsTheBitLength() {
            assertArrayEquals(new int[]{0, 0, 1, 2, 2, 3, 3, 4, 8},
                    Arrays.stream(new int[]{-1, 0, 1, 2, 3, 4, 7, 8, 255}).map(RLE::width).toArray());
        }

        @Test
        void testTheByteReaderReadsItsSliceOnly() {
            final var data = of(0xAA, 0x01, 0x02, 0x03, 0x04, 0x05, 0xBB);
            final var reader = new ByteReader(data, 1, 5, "slice");
            assertEquals(0x04030201, reader.int32());
            assertEquals(5, reader.position());
            assertEquals("Truncated slice: need 2 bytes at 5, only 1 left", corrupt(() -> reader.bits(16)));
            assertEquals(5L, reader.bits(8));
            assertEquals("Truncated slice: no more bytes to read", corrupt(reader::read));
            assertEquals(-2L, new ByteReader(of(0x03)).zigzag());
            final var packed = new ByteReader(of(0xB5, 0x01));
            packed.skip(3, 1);
            assertEquals(1, packed.position());
            assertArrayEquals(new long[]{0b1, 0b00}, packed.packed(2, 1));
            assertEquals("Truncated Parquet stream: not enough bit-packed bytes",
                    corrupt(() -> new ByteReader(of(0xFF)).packed(3, 3)));
            corrupt(() -> new ByteReader(of(0xFF)).skip(3, 3));
            assertArrayEquals(new long[4], new ByteReader(new byte[0]).packed(4, 0));
        }
    }
}
