package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnOrder;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.DataPageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.DataPageHeaderV2;
import com.libdbm.bigdata.format.parquet.internal.thrift.DictionaryPageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.KeyValue;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.DecimalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.IntType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimeType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageEncodingStats;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.SortingColumn;
import com.libdbm.bigdata.format.parquet.internal.thrift.Statistics;
import com.libdbm.bigdata.format.parquet.internal.thrift.Struct;
import com.libdbm.bigdata.format.parquet.internal.thrift.TType;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Thrift compact protocol and the Parquet structures: container lengths, LogicalType writes, bounded skip
 * recursion and failures of the compact reader, with round trips of every structure and the reference wire
 * bytes.
 */
class ThriftTests {

    private static CompactReader reader(final int... bytes) {
        final var data = new byte[bytes.length];
        for (var i = 0; i < bytes.length; i++) {
            data[i] = (byte) bytes[i];
        }
        return new CompactReader(data);
    }

    private static byte[] bytes(final Struct value) {
        final var writer = new CompactWriter();
        value.write(writer);
        return writer.bytes();
    }

    private static <T> T trip(final Struct value, final Function<CompactReader, T> read) {
        final var data = bytes(value);
        final var reader = new CompactReader(data);
        final var out = read.apply(reader);
        assertEquals(data.length, reader.consumed());
        return out;
    }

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
     * Encoding_stats is unused, so a value from a newer writer in it must not make the file unreadable.
     */
    @Test
    void testAnUnknownPageTypeInEncodingStatsDoesNotFailTheFooter(@TempDir final Path directory) throws IOException {
        final var path = directory.resolve("t.parquet");
        final var storage = new LocalStorage();
        final var location = Location.file(path.toString());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, location,
                ok(Table.rows("t", List.of(Map.of("x", 1L), Map.of("x", 2L))))));
        final var bytes = Files.readAllBytes(path);
        final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        final var start = bytes.length - 8 - length;
        final var metadata = FileMetaData.read(new CompactReader(Arrays.copyOfRange(bytes, start, start + length)));
        // Re-encode the footer and its column metadata from the same decoded value, so the column bytes appear
        // whole inside the footer; find them and insert field 13 (encoding_stats) before their stop byte.
        final var footer = bytes(metadata);
        final var column = bytes(metadata.groups().getFirst().columns().getFirst().metadata());
        var at = -1;
        for (var i = 0; i + column.length <= footer.length && at < 0; i++) {
            if (Arrays.equals(footer, i, i + column.length, column, 0, column.length)) {
                at = i + column.length - 1;
            }
        }
        assertTrue(at > 0);
        final var stats = new byte[]{
                0x09, 0x1A, // list field, long-form id 13
                0x1C, // one struct element
                0x15, (byte) 0xC6, 0x01, // page_type = 99 (unknown)
                0x15, 0x00, // encoding = PLAIN
                0x15, 0x02, // count = 1
                0x00, // end of PageEncodingStats
        };
        final var patched = new ByteArrayOutputStream();
        patched.write(footer, 0, at);
        patched.write(stats);
        patched.write(footer, at, footer.length - at);
        final var out = new ByteArrayOutputStream();
        out.write(bytes, 0, start);
        out.write(patched.toByteArray());
        out.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(patched.size()).array());
        out.write("PAR1".getBytes(StandardCharsets.US_ASCII));
        Files.write(path, out.toByteArray());
        final var table = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, location,
                ScanOptions.defaults()));
        assertEquals(List.of(1L, 2L), table.column("x").value().orElseThrow().values());
    }

    /**
     * The chunk's encodings are skipped, so an encoding value from a newer writer does not fail the footer.
     */
    @Test
    void testAnUnknownEncodingInTheChunkEncodingsDoesNotFailTheFooter() {
        final var metadata = new ColumnMetaData(ParquetType.INT64, List.of(Encoding.PLAIN), List.of("x"),
                CompressionCodec.UNCOMPRESSED, 1, 2, 3, null, 4, null, null, null, null, null, null);
        final var bytes = bytes(metadata);
        // Field 2, a list of one i32, holds PLAIN (0); make it 99, which no Encoding has.
        var at = -1;
        for (var i = 0; i + 3 <= bytes.length && at < 0; i++) {
            if (bytes[i] == 0x19 && bytes[i + 1] == 0x15 && bytes[i + 2] == 0x00) {
                at = i + 2;
            }
        }
        assertTrue(at > 0);
        final var patched = new ByteArrayOutputStream();
        patched.write(bytes, 0, at);
        patched.write(0xC6);
        patched.write(0x01);
        patched.write(bytes, at + 1, bytes.length - at - 1);
        final var read = ColumnMetaData.read(new CompactReader(patched.toByteArray()));
        assertEquals(List.of(), read.encodings());
        assertEquals(List.of("x"), read.path());
        assertEquals(4L, read.dataOffset());
    }

    @Nested
    class ThriftContainerLengths {

        @Test
        void testAListLongerThanTheBytesLeftIsCorrupt() {
            // 0xF5: a list of i32 whose length follows as a varint; 127 elements cannot fit in the one byte left.
            assertEquals("Thrift container declares 127 elements but 1 bytes remain",
                    corrupt(() -> reader(0xF5, 0x7F, 0x02).list()));
            corrupt(() -> reader(0xF5, 0xFF, 0xFF, 0xFF, 0x7F).set());
        }

        @Test
        void testAMapLongerThanTheBytesLeftIsCorrupt() {
            corrupt(() -> reader(0x64, 0x55, 0x02, 0x04).map());
        }

        @Test
        void testALengthEqualToTheBytesLeftStillReads() {
            final var list = reader(0x35, 0x02, 0x04, 0x06);
            list.list();
            assertEquals(List.of(1, 2, 3), List.of(list.i32(), list.i32(), list.i32()));
            assertEquals(1, reader(0x01, 0x55, 0x02, 0x04).map().length());
        }

        @Test
        void testANegativeLengthIsCorrupt() {
            // A ten-byte varint with bit 63 set: a negative length.
            corrupt(() -> reader(0xF5, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01).list());
        }
    }

    @Nested
    class ThriftLogicalTypeWrites {

        private static LogicalType roundTrip(final LogicalType logical) {
            return trip(logical, LogicalType::read);
        }

        @Test
        void testEachLogicalTypeRoundTripsThroughWriteThenRead() {
            assertEquals(Tag.STRING, roundTrip(Tag.STRING));
            assertEquals(Tag.DATE, roundTrip(Tag.DATE));
            assertEquals(new DecimalType(2, 10), roundTrip(new DecimalType(2, 10)));
            for (final var unit : TimeUnit.values()) {
                assertEquals(new TimestampType(true, unit), roundTrip(new TimestampType(true, unit)));
                assertEquals(new TimeType(false, unit), roundTrip(new TimeType(false, unit)));
            }
            assertEquals(new IntType(16, false), roundTrip(new IntType(16, false)));
        }

        @Test
        void testFooterAndPageStructsRoundTripThroughWriteThenRead() {
            assertTrue(trip(new ColumnOrder(true), ColumnOrder::read).typed());
            assertFalse(trip(new ColumnOrder(false), ColumnOrder::read).typed());
            assertEquals(new SortingColumn(3, true, true),
                    trip(new SortingColumn(3, true, true), SortingColumn::read));
            final var header = trip(new DataPageHeaderV2(10, 2, 9, Encoding.DELTA_BINARY_PACKED, 4, 5, false,
                    new Statistics(null, null, 2L, null, null, null)), DataPageHeaderV2::read);
            assertEquals(List.of(10, 2, 9, Encoding.DELTA_BINARY_PACKED, 4, 5, false, 2L),
                    List.of(header.values(), header.nulls(), header.rows(), header.encoding(),
                            header.definitionLength(), header.repetitionLength(), header.compressed(),
                            header.statistics().nulls()));
        }
    }

    @Nested
    class Resilience {

        /**
         * A chain of {@code depth} nested empty structs.
         */
        private static byte[] nested(final int depth) {
            final var writer = new CompactWriter();
            write(writer, depth);
            return writer.bytes();
        }

        private static void write(final CompactWriter writer, final int depth) {
            writer.begin();
            if (depth > 0) {
                writer.field(TType.STRUCT, 1);
                write(writer, depth - 1);
            }
            writer.stop();
            writer.end();
        }

        @Nested
        class ThriftSkipRecursionIsBounded {

            @Test
            void testAShallowNestedStructSkipsFine() {
                assertDoesNotThrow(() -> new CompactReader(nested(10)).skip(TType.STRUCT));
            }

            @Test
            void testATooDeepNestedStructThrowsInsteadOfOverflowing() {
                assertEquals("Thrift nesting exceeds max depth 64",
                        corrupt(() -> new CompactReader(nested(200)).skip(TType.STRUCT)));
            }
        }
    }

    @Nested
    class ThriftCompactReaderFailsLoud {

        @Test
        void testARunOfContinuationBytesThrowsVarintCapNoInfiniteLoop() {
            final var data = new int[16];
            Arrays.fill(data, 0x80);
            assertEquals("Thrift compact buffer varint is longer than 10 bytes", corrupt(reader(data)::i32));
        }

        @Test
        void testATruncatedBufferThrowsFormatExceptionNotRangeError() {
            assertEquals("Truncated Thrift compact buffer", corrupt(reader()::i8));
        }

        @Test
        void testReadDoubleOnAShortSliceThrowsNoParentBufferOverRead() {
            // A 4-byte slice of a larger buffer: f64 needs 8 and must refuse rather than read 4 bytes past it.
            final var parent = new byte[64];
            for (var i = 0; i < parent.length; i++) {
                parent[i] = (byte) i;
            }
            corrupt(new CompactReader(parent, 8, 4)::f64);
        }

        @Test
        void testReadStringWithAnOverLongLengthThrowsFormatException() {
            assertEquals("Truncated Thrift compact buffer", corrupt(reader(100, 1, 2, 3)::string));
        }

        @Test
        void testAVarintAtTheEndOfASliceDoesNotReadPastIt() {
            final var parent = new byte[]{(byte) 0x80, 0x01};
            assertEquals("Truncated Thrift compact buffer: a varint runs past the end",
                    corrupt(new CompactReader(parent, 0, 1)::i64));
        }

        @Test
        void testAnI32OutOfRangeIsCorrupt() {
            // Zigzag of 2^32, past the range of an i32.
            assertEquals("Thrift i32 value out of range: 4294967296",
                    corrupt(reader(0x80, 0x80, 0x80, 0x80, 0x20)::i32));
        }

        @Test
        void testInvalidUTF8IsCorrupt() {
            assertEquals("Invalid UTF-8 in a Thrift string", corrupt(reader(2, 0xC3, 0x28)::string));
        }

        @Test
        void testAnUnknownCompactTypeIsCorrupt() {
            assertEquals("Unknown compact type 13", corrupt(reader(0x1D)::field));
        }

        @Test
        void testAnInvalidEnumValueIsCorrupt() {
            final var writer = new CompactWriter();
            writer.begin();
            writer.i32(1, 0);
            writer.i32(2, 3);
            writer.i32(3, 99);
            writer.stop();
            writer.end();
            assertEquals("Invalid Encoding value for definition level: 99",
                    corrupt(() -> DataPageHeader.read(new CompactReader(writer.bytes()))));
            assertEquals("Invalid ParquetType value: 8", corrupt(() -> ParquetType.of(8)));
            assertEquals("Invalid FieldRepetitionType value: -1", corrupt(() -> Repetition.of(-1)));
        }

        @Test
        void testAnUnknownConvertedTypeReadsAsAbsent() {
            final var element = trip(SchemaElement.builder().name("x").build(), SchemaElement::read);
            assertNull(element.converted());
            final var writer = new CompactWriter();
            writer.begin();
            writer.i32(6, 99);
            writer.stop();
            writer.end();
            assertNull(SchemaElement.read(new CompactReader(writer.bytes())).converted());
        }

        @Test
        void testTheBoundaryReturnsTheValueWhenNothingThrows() {
            assertEquals(7L, ok(Malformed.capture(() -> reader(0x0E).i64())));
        }
    }

    /**
     * The footer structs are checked as Apache Thrift's {@code validate()} does, each naming the required fields it
     * lacks.
     */
    @Nested
    class RequiredFields {

        @Test
        void testAFooterLackingItsRequiredFieldsNamesThem() {
            // Only version (field 1, i32 1).
            assertEquals("Parquet footer lacks a required field (schema, num_rows, row_groups)",
                    corrupt(() -> FileMetaData.read(reader(0x15, 2, 0))));
        }

        @Test
        void testARowGroupLackingItsColumnsIsCorrupt() {
            // total_byte_size and num_rows (fields 2 and 3, i64 0), no columns.
            assertEquals("Parquet row group lacks a required field (columns)",
                    corrupt(() -> RowGroup.read(reader(0x26, 0, 0x16, 0, 0))));
            assertEquals("Parquet row group lacks a required field (columns, total_byte_size, num_rows)",
                    corrupt(() -> RowGroup.read(reader(0))));
        }

        @Test
        void testAColumnChunkLackingItsFileOffsetIsCorrupt() {
            assertEquals("Parquet column chunk lacks a required field (file_offset)",
                    corrupt(() -> ColumnChunk.read(reader(0))));
        }

        @Test
        void testColumnMetadataLackingItsRequiredFieldsNamesThem() {
            assertEquals("Parquet column metadata lacks a required field (type, encodings, path_in_schema, codec, "
                    + "num_values, total_uncompressed_size, total_compressed_size, data_page_offset)",
                    corrupt(() -> ColumnMetaData.read(reader(0))));
            // type (field 1, i32 1) alone.
            assertEquals("Parquet column metadata lacks a required field (encodings, path_in_schema, codec, "
                    + "num_values, total_uncompressed_size, total_compressed_size, data_page_offset)",
                    corrupt(() -> ColumnMetaData.read(reader(0x15, 2, 0))));
        }
    }

    @Nested
    class RoundTrips {

        private static final byte[] LOW = {1, 0, 0, 0, 0, 0, 0, 0};
        private static final byte[] HIGH = {9, 0, 0, 0, 0, 0, 0, 0};

        private static List<SchemaElement> schema() {
            return List.of(SchemaElement.builder().name("schema").children(2).build(),
                    SchemaElement.builder().name("ts").type(ParquetType.INT64).repetition(Repetition.OPTIONAL)
                            .converted(ConvertedType.TIMESTAMP_MICROS).id(7)
                            .logical(new TimestampType(true, TimeUnit.MICROS)).build(),
                    SchemaElement.builder().name("d").type(ParquetType.FIXED_LEN_BYTE_ARRAY).length(5)
                            .repetition(Repetition.REQUIRED).scale(2).precision(10)
                            .logical(new DecimalType(2, 10)).build());
        }

        private static ColumnMetaData column() {
            return new ColumnMetaData(ParquetType.INT64, List.of(Encoding.RLE_DICTIONARY, Encoding.PLAIN),
                    List.of("ts"), CompressionCodec.SNAPPY, 3, 100, 80, null, 40, null, 4L,
                    new Statistics(null, null, 1L, null, HIGH, LOW), null, null, null);
        }

        private static FileMetaData file() {
            final var chunk = new ColumnChunk(null, 4, column(), null, null, null, null, null);
            final var group = new RowGroup(List.of(chunk), 100, 3, null, 4L, 80L, 0);
            return new FileMetaData(1, schema(), 3, List.of(group), List.of(new KeyValue("k", "v")), "libbigdata",
                    List.of(new ColumnOrder(true), new ColumnOrder(true)));
        }

        private static PageHeader page() {
            return new PageHeader(PageType.DATA_PAGE, 20, 18, -123456789,
                    new DataPageHeader(3, Encoding.RLE_DICTIONARY, Encoding.RLE, Encoding.RLE, null), null, null);
        }

        @Test
        void testTheWriterWritesTheExpectedBytes() {
            // The output of a reference compact writer for the same structures.
            assertEquals("1502193c4806736368656d6115040015042502180274732514350e1c8c111c2c0000000000150e150a1500180164"
                    + "350415142c5c150415140000001606191c191c26081c15041925100019180274731502160616c80116a00126502608"
                    + "1c3602280809000000000000001808010000000000000000000016c8011606260816a001140000191c18016b180176"
                    + "00180a6c696262696764617461192c1c00001c000000", HexFormat.of().formatHex(bytes(file())));
            assertEquals("15001528152415a9b4de751c15061510150615060000", HexFormat.of().formatHex(bytes(page())));
        }

        @Test
        void testFileMetaDataRoundTrips() {
            final var read = trip(file(), FileMetaData::read);
            assertEquals(schema(), read.schema());
            assertEquals(List.of(new KeyValue("k", "v")), read.metadata());
            assertEquals("libbigdata", read.creator());
            assertEquals(List.of(new ColumnOrder(true), new ColumnOrder(true)), read.orders());
            final var group = read.groups().getFirst();
            assertEquals(List.of(100L, 3L, 4L, 80L, 0), List.of(group.bytes(), group.rows(), group.offset(),
                    group.compressed(), group.ordinal()));
            assertNull(group.sorting());
            final var chunk = group.columns().getFirst();
            assertEquals(4, chunk.offset());
            final var column = chunk.metadata();
            // The encodings are skipped on read.
            assertEquals(List.of(ParquetType.INT64, List.of(), List.of("ts"),
                    CompressionCodec.SNAPPY, 3L, 100L, 80L, 40L, 4L),
                    List.of(column.type(), column.encodings(),
                            column.path(), column.codec(), column.values(), column.uncompressed(), column.compressed(),
                            column.dataOffset(), column.dictionaryOffset()));
            assertNull(column.indexOffset());
            assertArrayEquals(LOW, column.statistics().minValue());
            assertArrayEquals(HIGH, column.statistics().maxValue());
            assertEquals(1L, column.statistics().nulls());
        }

        @Test
        void testEveryOptionalFieldRoundTrips() {
            final var stats = trip(new Statistics(HIGH, LOW, 1L, 2L, HIGH, LOW), Statistics::read);
            assertArrayEquals(HIGH, stats.max());
            assertArrayEquals(LOW, stats.min());
            assertEquals(List.of(1L, 2L), List.of(stats.nulls(), stats.distinct()));
            final var chunk = trip(new ColumnChunk("other.parquet", 8, null, 10L, 11, 12L, 13, null),
                    ColumnChunk::read);
            assertEquals(new ColumnChunk("other.parquet", 8, null, 10L, 11, 12L, 13, null), chunk);
            final var sorting = List.of(new SortingColumn(0, false, true));
            final var group = trip(new RowGroup(List.of(), 1, 2, sorting, null, null, null), RowGroup::read);
            assertEquals(new RowGroup(List.of(), 1, 2, sorting, null, null, null), group);
            final var element = SchemaElement.builder().name("u").type(ParquetType.INT32)
                    .repetition(Repetition.REPEATED).converted(ConvertedType.UINT16).logical(new IntType(16, false))
                    .build();
            assertEquals(element, trip(element, SchemaElement::read));
            final var page = new PageHeader(PageType.DICTIONARY_PAGE, 5, 6, null, null, null,
                    new DictionaryPageHeader(2, Encoding.PLAIN, true));
            assertEquals(page, trip(page, PageHeader::read));
            final var v2 = new PageHeader(PageType.DATA_PAGE_V2, 5, 6, 7, null,
                    new DataPageHeaderV2(1, 0, 1, Encoding.PLAIN, 0, 0, null, null), null);
            assertEquals(v2, trip(v2, PageHeader::read));
            assertEquals(page(), trip(page(), PageHeader::read));
            // The encodings and encoding_stats are written and skipped on read.
            final var metadata = new ColumnMetaData(ParquetType.BYTE_ARRAY, List.of(Encoding.PLAIN), List.of("a", "b"),
                    CompressionCodec.ZSTD, 1, 2, 3, List.of(new KeyValue("k", null)), 4, 5L, null, null,
                    List.of(new PageEncodingStats(PageType.DATA_PAGE, Encoding.PLAIN, 1)), null, null);
            assertEquals(new ColumnMetaData(ParquetType.BYTE_ARRAY, List.of(), List.of("a", "b"),
                    CompressionCodec.ZSTD, 1, 2, 3, List.of(new KeyValue("k", null)), 4, 5L, null, null, null, null,
                    null),
                    trip(metadata, ColumnMetaData::read));
            for (final var tag : Tag.values()) {
                assertEquals(tag, trip(tag, LogicalType::read));
            }
        }

        @Test
        void testTheBloomFilterOffsetAndLengthRoundTrip() {
            // Both are read: a reader prunes by the filter they locate.
            final var metadata = new ColumnMetaData(ParquetType.INT32, List.of(), List.of(), CompressionCodec.GZIP, 0,
                    0, 0, null, 0, null, null, null, null, 99L, 40);
            final var read = trip(metadata, ColumnMetaData::read);
            assertEquals(99L, read.bloomOffset());
            assertEquals(40, read.bloomLength());
        }

        @Test
        void testUnknownFieldsAndMembersAreSkipped() {
            final var writer = new CompactWriter();
            writer.begin();
            writer.string(4, "x");
            writer.i64(20, 5L);
            writer.list(21, TType.STRING, List.of("a", "b"), CompactWriter::string);
            writer.bool(22, true);
            writer.field(TType.STRUCT, 10);
            writer.begin();
            writer.empty(17);
            writer.stop();
            writer.end();
            writer.stop();
            writer.end();
            final var element = SchemaElement.read(new CompactReader(writer.bytes()));
            assertEquals("x", element.name());
            assertNull(element.logical());
        }
    }
}
