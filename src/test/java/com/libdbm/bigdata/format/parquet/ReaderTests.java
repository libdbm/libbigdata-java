package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.parquet.internal.encoding.Decoder;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.schema.Tree;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.SequenceInputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.IntFunction;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link ParquetReader}: the read cap, bounded batches, external files, booleans and strings, streamed batches against
 * an eager read, byte stream split, the supported encodings, reads through Storage, resources on failure and the
 * projection check, and every fixture read whole and in batches against a reference
 * reader over the same files ({@code reads.tsv}). A file a test writes first is written by
 * {@link ParquetWriter} ({@link Written}), named as the reference writer's output for it under {@code written/}, which
 * {@code WriterTests} compares with it.
 */
class ReaderTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();
    private static final Map<String, Location> WRITTEN = new HashMap<>();
    private static final String DATA = "parquet-testing/data/";
    private static final LocalStorage LOCAL = new LocalStorage();
    private static final ScanOptions UNCAPPED = ScanOptions.builder().maxRows(null).maxBytes(null).build();
    private static final ParquetOptions TOLERANT = ParquetOptions.builder().tolerate(true).build();
    @TempDir
    static Path written;

    /**
     * The file {@code name}: under {@code written/}, the table the test writes, written by {@link ParquetWriter}
     * and edited as the reference script edits it; otherwise the fixture.
     */
    private static Location file(final String name) {
        if (!name.startsWith("written/")) {
            return Chunks.fixture(name);
        }
        return WRITTEN.computeIfAbsent(name, key -> Written.write(written, key.substring("written/".length())));
    }

    private static Result<Table, ErrorDetails> read(final String name) {
        return read(name, ParquetOptions.defaults(), ScanOptions.defaults());
    }

    private static Result<Table, ErrorDetails> read(final String name, final ParquetOptions options,
            final ScanOptions scan) {
        return new ParquetReader(options).read(LOCAL, file(name), scan);
    }

    /**
     * Every batch of the fixture {@code name}; an Err fails the test.
     */
    private static List<Table> batches(final String name, final int size, final ParquetOptions options) {
        try (var batches = new ParquetReader(options).batches(LOCAL, file(name), size,
                ScanOptions.defaults())) {
            return batches.map(batch -> ok(batch)).toList();
        }
    }

    private static Column column(final Table table, final String name) {
        return table.column(name).value().orElseThrow();
    }

    private static List<Object> values(final Table table, final String name) {
        return column(table, name).values();
    }

    /**
     * The values of column {@code name} across {@code batches}, joined.
     */
    private static List<Object> joined(final List<Table> batches, final String name) {
        final var out = new ArrayList<Object>();
        for (final var batch : batches) {
            out.addAll(values(batch, name));
        }
        return out;
    }

    private static int rows(final List<Table> batches) {
        return batches.stream().mapToInt(Table::size).sum();
    }

    private static List<Object> holes(final List<Object> values) {
        final var out = new ArrayList<Object>(values);
        for (var i = 0; i < out.size(); i += 5) {
            out.set(i, null);
        }
        return out;
    }

    private static byte[] bytes(final String name) {
        return Written.read(Path.of(file(name).path()));
    }

    /**
     * {@code dictionary_numeric.parquet}: DuckDB, 9000 rows, row groups of 4096, each column also with nulls.
     */
    @Test
    void testDictionaryEncodedInt64DoubleAndInt32ColumnsReadBack() {
        final var table = ok(read("dictionary_numeric.parquet"));
        final var longs = new ArrayList<Object>();
        final var doubles = new ArrayList<Object>();
        final var ints = new ArrayList<Object>();
        for (var i = 0; i < 9000; i++) {
            longs.add((long) (i % 13) * 1000003);
            doubles.add((i % 11) * 0.25);
            ints.add((long) (i % 17) - 8);
        }
        assertEquals(longs, values(table, "l"));
        assertEquals(doubles, values(table, "d"));
        assertEquals(ints, values(table, "n"));
        assertEquals(holes(longs), values(table, "lh"));
        assertEquals(holes(doubles), values(table, "dh"));
        assertEquals(holes(ints), values(table, "nh"));
    }

    @Test
    void testAMissingPathIsKindMissingForEveryReader(@TempDir final Path directory) {
        failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL,
                Location.file(directory.resolve("none.parquet").toString()), ScanOptions.defaults()), Kind.MISSING);
    }

    @Test
    void testACorruptFileIsKindCorrupt(@TempDir final Path directory) throws IOException {
        final var parquet = Files.write(directory.resolve("bad.parquet"), new byte[64]);
        failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, Location.file(parquet.toString()),
                ScanOptions.defaults()), Kind.CORRUPT);
    }

    /**
     * Counts, flat and nested: a file of two row groups of five rows, its footer edited, read whole and in batches of
     * 3. Each mutant fails with the reference message, the same on both paths.
     */
    abstract static class Counts {

        private static final Map<String, String> FLAT = Map.of(
                "group_rows_minus", "Parquet row group declares 4 rows but its columns hold more",
                "group_rows_plus", "Parquet row group declares 6 rows but column id holds 5",
                "both_rows_minus", "Parquet row group declares 4 rows but its columns hold more",
                "both_rows_plus", "Parquet row group declares 6 rows but column id holds 5",
                "chunk_values_minus", "Parquet column \"id\" pages hold more than the 4 values its metadata declares",
                "chunk_values_plus", "Parquet row group declares 5 rows but column id holds 6");
        private static final Map<String, String> NESTED = Map.of(
                "group_rows_minus", "Parquet row group declares 4 rows but holds 5 records",
                "group_rows_plus", "Parquet row group declares 6 rows but holds 5 records",
                "both_rows_minus", "Parquet row group declares 4 rows but holds 5 records",
                "both_rows_plus", "Parquet row group declares 6 rows but holds 5 records",
                "chunk_values_minus", "Parquet column \"id\" pages hold more than the 4 values its metadata declares",
                "chunk_values_plus", "Column id holds 5 values, metadata says 6",
                "nested_values_minus",
                "Parquet column \"tags.list.element\" pages hold more than the 9 values its metadata declares");
        @TempDir
        Path directory;
        private Path path;
        private byte[] base;

        private static RowGroup rows(final RowGroup group, final long delta) {
            return new RowGroup(group.columns(), group.bytes(), group.rows() + delta, group.sorting(), group.offset(),
                    group.compressed(), group.ordinal());
        }

        /**
         * {@code footer} with the first row group's rows moved by {@code delta}, and the file's by {@code file}.
         */
        private static FileMetaData rows(final FileMetaData footer, final long delta, final long file) {
            final var groups = new ArrayList<>(footer.groups());
            groups.set(0, rows(groups.getFirst(), delta));
            return new FileMetaData(footer.version(), footer.schema(), footer.rows() + file, groups,
                    footer.metadata(), footer.creator(), footer.orders());
        }

        /**
         * {@code footer} with the values of the first row group's chunk {@code index} moved by {@code delta}.
         */
        static FileMetaData values(final FileMetaData footer, final int index, final long delta) {
            final var group = footer.groups().getFirst();
            final var chunks = new ArrayList<>(group.columns());
            final var chunk = chunks.get(index);
            final var meta = chunk.metadata();
            chunks.set(index, new ColumnChunk(chunk.path(), chunk.offset(), new ColumnMetaData(meta.type(),
                    meta.encodings(), meta.path(), meta.codec(), meta.values() + delta, meta.uncompressed(),
                    meta.compressed(), meta.metadata(), meta.dataOffset(), meta.indexOffset(),
                    meta.dictionaryOffset(), meta.statistics(), meta.encodingStats(), meta.bloomOffset(),
                    meta.bloomLength()),
                    chunk.offsetIndexOffset(), chunk.offsetIndexLength(), chunk.columnIndexOffset(),
                    chunk.columnIndexLength(), chunk.encrypted()));
            final var groups = new ArrayList<>(footer.groups());
            groups.set(0, new RowGroup(chunks, group.bytes(), group.rows(), group.sorting(), group.offset(),
                    group.compressed(), group.ordinal()));
            return new FileMetaData(footer.version(), footer.schema(), footer.rows(), groups, footer.metadata(),
                    footer.creator(), footer.orders());
        }

        abstract boolean nested();

        @BeforeEach
        void setup() throws IOException {
            final var fields = new ArrayList<>(List.of(Field.of("id", DataType.INT64), Field.decimal("d", 10, 2)));
            if (nested()) {
                fields.add(Field.nested("tags", DataType.LIST, List.of(Field.of("element", DataType.INT64))));
            }
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0L; i < 10; i++) {
                final var row = new LinkedHashMap<String, Object>();
                row.put("id", i);
                row.put("d", BigInteger.valueOf(i * 101));
                if (nested()) {
                    row.put("tags", List.of(i, i));
                }
                rows.add(row);
            }
            final var table = ok(Table.rows("t", rows, new Schema(fields)));
            path = directory.resolve(nested() ? "nested.parquet" : "flat.parquet");
            ok(new ParquetWriter(ParquetOptions.builder().rows(5).build()).write(LOCAL,
                    Location.file(path.toString()), table));
            base = Files.readAllBytes(path);
        }

        /**
         * The file with its footer {@code edit}ed.
         */
        private void patch(final UnaryOperator<FileMetaData> edit) throws IOException {
            final var length = ByteBuffer.wrap(base, base.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            final var start = base.length - 8 - length;
            final var footer = edit.apply(FileMetaData.read(new CompactReader(Arrays.copyOfRange(base, start,
                    start + length))));
            final var writer = new CompactWriter();
            footer.write(writer);
            final var bytes = writer.bytes();
            final var out = ByteBuffer.allocate(start + bytes.length + 8).order(ByteOrder.LITTLE_ENDIAN);
            out.put(base, 0, start).put(bytes).putInt(bytes.length).put("PAR1".getBytes(StandardCharsets.US_ASCII));
            Files.write(path, out.array());
        }

        /**
         * Each read: whole, and in batches of 3; a row count, or the failure's kind and message.
         */
        private List<String> reads() {
            final var location = Location.file(path.toString());
            final var reader = new ParquetReader(ParquetOptions.defaults());
            final var whole = reader.read(LOCAL, location, ScanOptions.defaults());
            final var out = new ArrayList<String>();
            out.add(whole.ok() ? String.valueOf(whole.value().size())
                    : whole.error().kind() + " " + whole.error().message());
            var rows = 0;
            String failed = null;
            try (var batches = reader.batches(LOCAL, location, 3, ScanOptions.defaults())) {
                for (final var batch : batches.toList()) {
                    if (batch.ok()) {
                        rows += batch.value().size();
                    } else {
                        failed = batch.error().kind() + " " + batch.error().message();
                    }
                }
            }
            out.add(failed != null ? failed : String.valueOf(rows));
            return out;
        }

        /**
         * The mutant {@code name} is CORRUPT both ways, with the reference message on each.
         */
        void corrupt(final String name, final UnaryOperator<FileMetaData> edit) throws IOException {
            patch(edit);
            final var message = "corrupt " + (nested() ? NESTED : FLAT).get(name);
            assertEquals(List.of(message, message), reads(), name);
        }

        @Test
        void testAnIntactFileReadsEveryRowBothWays() {
            assertEquals(List.of("10", "10"), reads());
        }

        @Test
        void testTheFilesOwnRowCountAloneIsNotBelieved() throws IOException {
            // As pyarrow and DuckDB read it: parquet-mr wrote 0 there.
            patch(footer -> rows(footer, 0, -footer.rows()));
            assertEquals(List.of("10", "10"), reads());
        }

        @Test
        void testARowGroupsRowsMinus1IsCorruptBothWays() throws IOException {
            corrupt("group_rows_minus", footer -> rows(footer, -1, 0));
        }

        @Test
        void testARowGroupsRowsPlus1IsCorruptBothWays() throws IOException {
            corrupt("group_rows_plus", footer -> rows(footer, 1, 0));
        }

        @Test
        void testARowGroupsAndTheFilesRowsMinus1IsCorruptBothWays() throws IOException {
            corrupt("both_rows_minus", footer -> rows(footer, -1, -1));
        }

        @Test
        void testARowGroupsAndTheFilesRowsPlus1IsCorruptBothWays() throws IOException {
            corrupt("both_rows_plus", footer -> rows(footer, 1, 1));
        }

        @Test
        void testAChunksValuesMinus1IsCorruptBothWays() throws IOException {
            corrupt("chunk_values_minus", footer -> values(footer, 0, -1));
        }

        @Test
        void testAChunksValuesPlus1IsCorruptBothWays() throws IOException {
            corrupt("chunk_values_plus", footer -> values(footer, 0, 1));
        }
    }

    @Nested
    class ReadCap {

        @Test
        void testReadThrowsPastMaxRowsNullReadsAll() {
            failsWith(read("written/cap.parquet", ParquetOptions.defaults(), ScanOptions.builder().maxRows(100L)
                    .build()), Kind.LIMIT, "Parquet result exceeds maxRows=100");
            assertEquals(1000, ok(read("written/cap.parquet", ParquetOptions.defaults(), ScanOptions.builder()
                    .maxRows(null).build())).size());
        }

        @Test
        void testReadThrowsPastMaxBytesMemoryCap() {
            failsWith(read("written/cap.parquet", ParquetOptions.defaults(), ScanOptions.builder().maxBytes(64L)
                    .build()), Kind.LIMIT, "Parquet result exceeds maxBytes=64");
            assertEquals(1000, ok(read("written/cap.parquet", ParquetOptions.defaults(), ScanOptions.builder()
                    .maxBytes(null).build())).size());
        }

        /**
         * Each row group's declared size is checked before it is decoded, so a group over the cap fails with
         * LIMIT even when its pages are corrupt; and the decoded size after, which the declared size understates.
         */
        @Test
        void testTheDeclaredSizeIsCheckedBeforeDecodingAndTheDecodedSizeAfter() {
            failsWith(read(DATA + "datapage_v1-corrupt-checksum.parquet", ParquetOptions.defaults(),
                    ScanOptions.builder().maxRows(1L).build()), Kind.LIMIT);
            final var footer = ok(Footer.read(LOCAL, file("written/cap.parquet")));
            final var declared = footer.groups().getFirst().bytes();
            assertTrue(declared * 2 <= 1000, "declared " + declared);
            failsWith(read("written/cap.parquet", ParquetOptions.defaults(), ScanOptions.builder().maxBytes(1000L)
                    .build()), Kind.LIMIT, "Parquet result exceeds maxBytes=1000");
        }

        @Test
        void testDefaultCapsClearANormalFile() {
            assertEquals(1000, ok(read("written/cap.parquet")).size());
        }
    }

    @Nested
    class BatchBounded {

        @Test
        void testFlatColumnsSmallSizeBatchesConcatToRead() {
            final var whole = ok(read("written/flat.parquet"));
            final var batches = batches("written/flat.parquet", 100, ParquetOptions.defaults());
            assertTrue(batches.size() > 1);
            assertTrue(batches.stream().allMatch(batch -> batch.size() <= 100));
            assertEquals(1000, rows(batches));
            for (final var name : List.of("id", "v", "s")) {
                assertEquals(values(whole, name), joined(batches, name), name);
            }
        }

        @Test
        void testManySmallIntBatchesStayValueAlignedAcrossPages() {
            final var whole = ok(read("written/pages.parquet"));
            final var batches = batches("written/pages.parquet", 257, ParquetOptions.defaults());
            assertTrue(batches.size() > 1);
            assertEquals(values(whole, "k"), joined(batches, "k"));
        }

        /**
         * A batch size below 1 is INVALID, the stream's only element.
         */
        @Test
        void testABatchSizeBelowOneIsInvalid() {
            try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL,
                    file("written/pages.parquet"), 0, ScanOptions.defaults())) {
                final var all = batches.toList();
                assertEquals(1, all.size());
                failsWith(all.getFirst(), Kind.INVALID, "The batch size must be at least 1: 0");
            }
        }
    }

    /**
     * The CSV and JSON string readers' caps.
     */
    @Nested
    class ReaderStringCaps {

        private static final String CSV = "a,b\n1,2\n3,4\n5,6\n";

        @Test
        void testCSVReadStringCapsRowsNullOptsOut() {
            final var reader = new CSVReader(CSVOptions.defaults());
            failsWith(reader.read(CSV, ScanOptions.builder().maxRows(2L).build()), Kind.LIMIT);
            assertEquals(3, ok(reader.read(CSV, ScanOptions.builder().maxRows(null).build())).size());
        }

        @Test
        void testCSVReadStringCapsBytes() {
            failsWith(new CSVReader(CSVOptions.defaults()).read(CSV, ScanOptions.builder().maxBytes(4L).build()),
                    Kind.LIMIT);
        }

        @Test
        void testJSONReadStringCapsRowsNullOptsOut() {
            final var json = "[{\"a\":1},{\"a\":2},{\"a\":3}]";
            final var reader = new JSONReader(JSONOptions.defaults());
            failsWith(reader.read(json, ScanOptions.builder().maxRows(2L).build()), Kind.LIMIT);
            assertEquals(3, ok(reader.read(json, ScanOptions.builder().maxRows(null).build())).size());
        }

        @Test
        void testJSONReadStreamStopsBufferingAtTheByteCap() {
            final var body = new SequenceInputStream(
                    new ByteArrayInputStream("[{\"a\":1},".getBytes(StandardCharsets.UTF_8)),
                    new ByteArrayInputStream("{\"a\":2},{\"a\":3}]".getBytes(StandardCharsets.UTF_8)));
            failsWith(new JSONReader(JSONOptions.defaults()).read(body, ScanOptions.builder().maxBytes(4L).build()),
                    Kind.LIMIT);
        }
    }

    /**
     * A projected read: the footer read finds the unknown column.
     */
    @Nested
    class ProjectionGuardRelocated {

        @Test
        void testParquetProjectionOfAnUnknownColumnThrows() {
            final var scan = ScanOptions.builder().projection(List.of("id", "ghost")).build();
            failsWith(DataFrame.read(LOCAL, file("written/sample.parquet"), ParquetOptions.defaults(), scan),
                    Kind.INVALID, "Unknown column(s) in projection: ghost");
            // The reader's read, schema and batches check the projection too, and a known projection reads in
            // file order.
            failsWith(read("written/sample.parquet", ParquetOptions.defaults(), scan), Kind.INVALID,
                    "Unknown column(s) in projection: ghost");
            failsWith(new ParquetReader(ParquetOptions.defaults()).schema(LOCAL,
                    file("written/sample.parquet"), scan), Kind.INVALID);
            try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL,
                    file("written/sample.parquet"), 10, scan)) {
                failsWith(batches.toList().getFirst(), Kind.INVALID);
            }
            final var table = ok(read("written/sample.parquet", ParquetOptions.defaults(),
                    ScanOptions.builder().projection(List.of("name", "id")).build()));
            assertEquals(List.of("id", "name"), table.schema().fields().stream().map(Field::name).toList());
        }

        /**
         * Optional columns pass over a column the file lacks.
         */
        @Test
        void testOptionalColumnsPassOverAColumnTheFileLacks() {
            final var scan = ScanOptions.builder().projection(List.of("id", "absent")).build();
            final var table = ok(read("nested_pages.parquet", ParquetOptions.builder().optional(true).build(), scan));
            assertEquals(List.of("id"), table.schema().fields().stream().map(Field::name).toList());
            failsWith(read("nested_pages.parquet", ParquetOptions.defaults(), scan), Kind.INVALID);
        }
    }

    /**
     * The uint64 round trip is in {@code WriterTests}.
     */
    @Nested
    class ExternalRead {

        @Test
        void testLegacy2LevelLISTReadsAsAListOfListsParquetMr() {
            assertEquals(List.of(List.of(1L, 2L), List.of(3L, 4L)),
                    values(ok(read(DATA + "old_list_structure.parquet")), "a").getFirst());
        }

        @Test
        void testUnsignedIntsReadLosslesslyUint8Uint16Uint32WidenUint64BigInt() {
            final var table = ok(read("parquet/uint_pyarrow.parquet"));
            final var fields = new LinkedHashMap<String, Field>();
            table.schema().fields().forEach(field -> fields.put(field.name(), field));
            assertEquals(DataType.INT16, fields.get("u8").type());
            assertEquals(DataType.INT32, fields.get("u16").type());
            assertEquals(DataType.INT64, fields.get("u32").type());
            // uint64 exceeds int64: decimal(20,0), as Spark maps it.
            assertEquals(DataType.DECIMAL, fields.get("u64").type());
            assertEquals(20, fields.get("u64").precision());
            assertEquals(0, fields.get("u64").scale());
            final var row = table.row(0);
            assertEquals(200L, row.get("u8"));
            assertEquals(60000L, row.get("u16"));
            assertEquals(4000000000L, row.get("u32"));
            assertEquals(new Decimal(new BigInteger("18000000000000000000"), 0), row.get("u64"));
        }

        @Test
        void testBYTESTREAMSPLITWithNullsDecodesPresentCountPyarrow() {
            final var h = values(ok(read("parquet/bss_nullable_pyarrow.parquet")), "h");
            assertEquals(5, h.size());
            assertEquals(1.5, (Double) h.getFirst(), 1e-6);
            assertNull(h.get(1));
            assertEquals(3.5, (Double) h.get(2), 1e-6);
            assertNull(h.get(3));
            assertEquals(5.5, (Double) h.get(4), 1e-6);
        }

        @Test
        void testFLBAByteArrayIntDecimalsReadAsUnscaledBigInt() {
            for (final var file : List.of("fixed_length_decimal.parquet", "byte_array_decimal.parquet",
                    "int32_decimal.parquet", "int64_decimal.parquet")) {
                final var value = values(ok(read(DATA + file)), "value").getFirst();
                assertEquals(BigInteger.valueOf(100), value, file);
            }
        }

        @Test
        void testSparkINT96TimestampsDecodeExtremeValuesFailLoud() {
            // A year-290000 value is beyond the supported timestamp range: CORRUPT by default, null when tolerated.
            failsWith(read(DATA + "int96_from_spark.parquet"), Kind.CORRUPT);
            final var values = values(ok(read(DATA + "int96_from_spark.parquet", TOLERANT, ScanOptions.defaults())),
                    "a");
            assertEquals(Instant.parse("2024-01-01T20:34:56.123456Z"), values.getFirst());
            assertNull(values.getLast());
        }
    }

    @Nested
    class BooleansReadAsBoolColumn {

        @Test
        void testRLEAndPLAINPagesWithNulls() {
            final var table = ok(read("booleans_pages.parquet"));
            final var b = new ArrayList<Object>();
            final var r = new ArrayList<Object>();
            for (var i = 0; i < 3000; i++) {
                b.add(i % 13 == 0 ? null : i % 3 == 0);
                r.add(i % 5 != 0);
            }
            assertInstanceOf(BoolColumn.class, column(table, "b"));
            assertEquals(b, values(table, "b"));
            assertInstanceOf(BoolColumn.class, column(table, "r"));
            assertEquals(r, values(table, "r"));
        }

        @Test
        void testV1PLAINPagesWrittenByThisLibrary() {
            final var expected = new ArrayList<Object>();
            for (var i = 0; i < 1000; i++) {
                expected.add(i % 7 == 0 ? null : i % 2 == 0);
            }
            final var column = column(ok(read("written/booleans.parquet")), "flag");
            assertInstanceOf(BoolColumn.class, column);
            assertEquals(expected, column.values());
        }

        @Test
        void testAShortPageIsAFormatException() {
            final var decoder = new Decoder(ParquetType.BOOLEAN, null, 0, 0, false);
            assertEquals(Kind.CORRUPT, Malformed.capture(() -> decoder.typed(new byte[1], 0, 1, 9, Encoding.PLAIN,
                    new byte[9], 0)).error().kind());
            final var data = new byte[]{9, 0, 0, 0, 0};
            assertEquals(Kind.CORRUPT, Malformed.capture(() -> decoder.typed(data, 0, data.length, 4, Encoding.RLE,
                    new byte[4], 0)).error().kind());
        }
    }

    @Nested
    class StringColumnsReadAsStringColumn {

        @Test
        void testDuckDBJSONColumnsReadAsText() {
            final var table = ok(read("duckdb_json.parquet"));
            assertEquals(DataType.STRING, table.schema().field("j").orElseThrow().type());
            assertEquals(List.of("{\"a\":0}", "{\"a\":1}", "{\"a\":2}"), values(table, "j"));
            assertEquals(List.of(0L, 1L, 2L), values(table, "id"));
        }

        @Test
        void testDuckDBINTERVALColumnsReadINTERVALIsConvertedType21() {
            final var table = ok(read("duckdb_interval.parquet"));
            assertEquals(List.of(0L, 1L, 2L), values(table, "id"));
            // An interval.
            assertEquals(DataType.INTERVAL, table.schema().field("d").orElseThrow().type());
        }

        @Test
        void testConvertedTypesFollowTheSpecNumbering() {
            assertEquals(17, ConvertedType.INT32.value());
            assertEquals(18, ConvertedType.INT64.value());
            assertEquals(19, ConvertedType.JSON.value());
            assertEquals(20, ConvertedType.BSON.value());
            assertEquals(21, ConvertedType.INTERVAL.value());
        }

        @Test
        void testFIXEDLENBYTEARRAYWithAUTF8Annotation() {
            final var column = column(ok(read("fixed_utf8.parquet")), "code");
            assertInstanceOf(StringColumn.class, column);
            final var expected = new ArrayList<Object>();
            final var codes = List.of("abc", "xyz", "ét", "q12");
            for (var i = 0; i < 40; i++) {
                expected.add(i % 7 == 0 ? null : codes.get(i % 4));
            }
            assertEquals(expected, column.values());
            final var batches = batches("fixed_utf8.parquet", 9, ParquetOptions.defaults());
            assertEquals(5, batches.size());
            assertEquals(expected, joined(batches, "code"));
        }

        @Test
        void testDictionaryEncodedWithNulls() {
            final var column = column(ok(read("streaming_v2.parquet")), "s");
            assertInstanceOf(StringColumn.class, column);
            final var expected = new ArrayList<Object>();
            for (var i = 0; i < 6000; i++) {
                expected.add(i % 5 == 0 ? null : "s" + i % 97);
            }
            assertEquals(expected, column.values());
        }

        @Test
        void testPLAINFromOurWriter() {
            final var expected = new ArrayList<Object>();
            for (var i = 0; i < 3000; i++) {
                expected.add(i % 7 == 0 ? null : i % 2 == 0 ? "v" + i : "日本" + i);
            }
            final var column = column(ok(read("written/plain.parquet")), "s");
            assertInstanceOf(StringColumn.class, column);
            assertEquals(expected, column.values());
        }

        @Test
        void testMalformedUTF8ReadsAsReplacementCharacters() {
            final var expected = Arrays.<Object>asList("ok", "�QQQ", null);
            final var column = column(ok(read("written/malformed.parquet")), "s");
            assertInstanceOf(StringColumn.class, column);
            assertEquals(expected, column.values());
            final var batches = batches("written/malformed.parquet", 2, ParquetOptions.defaults());
            for (final var batch : batches) {
                assertInstanceOf(StringColumn.class, column(batch, "s"));
            }
            assertEquals(expected, joined(batches, "s"));
        }
    }

    /**
     * text_matrix_v1.parquet and text_matrix_v2.parquet: pyarrow, 1000 rows in pages of about 512 bytes, V1 and V2
     * data pages. Each of text (s_) and binary (b_) is written PLAIN, dictionary and DELTA_LENGTH_BYTE_ARRAY, with
     * nulls, empty values and multi-byte UTF-8.
     */
    @Nested
    class StringAndBinaryColumns {

        private static final Map<String, List<String>> EXPECTED = expected();

        private static String text(final int i) {
            if (i % 5 == 0) {
                return null;
            }
            return i % 13 == 0 ? "" : "v" + i + "-" + "é".repeat(i % 4) + "日".repeat(i % 3) + "x".repeat(i % 7);
        }

        private static String key(final int i) {
            return i % 6 == 0 ? null : "k" + i % 9 + "ü".repeat(i % 2);
        }

        private static byte[] blob(final int i) {
            if (i % 5 == 0) {
                return null;
            }
            final var out = new byte[i % 3 * 4];
            for (var k = 0; k < i % 3; k++) {
                out[k * 4] = (byte) (i % 256);
                out[k * 4 + 1] = (byte) 0xFF;
                out[k * 4 + 2] = 0x00;
                out[k * 4 + 3] = (byte) (i % 7);
            }
            return out;
        }

        private static byte[] keyblob(final int i) {
            return i % 6 == 0 ? null : new byte[]{(byte) 0xC3, (byte) (i % 9)};
        }

        private static Map<String, List<String>> expected() {
            final var columns = new LinkedHashMap<String, IntFunction<Object>>();
            columns.put("s_plain", StringAndBinaryColumns::text);
            columns.put("s_dict", StringAndBinaryColumns::key);
            columns.put("s_delta", StringAndBinaryColumns::text);
            columns.put("b_plain", StringAndBinaryColumns::blob);
            columns.put("b_dict", StringAndBinaryColumns::keyblob);
            columns.put("b_delta", StringAndBinaryColumns::blob);
            final var out = new LinkedHashMap<String, List<String>>();
            columns.forEach((name, value) -> out.put(name, IntStream.range(0, 1000)
                    .mapToObj(i -> ColumnTests.Fixtures.text(value.apply(i))).toList()));
            return out;
        }

        private static List<String> text(final List<Object> values) {
            return values.stream().map(ColumnTests.Fixtures::text).toList();
        }

        /**
         * The fixture and options of {@code mode}: strict or tolerant, then V1 or V2.
         */
        private static Map.Entry<String, ParquetOptions> mode(final String mode) {
            final var options = mode.startsWith("tolerant") ? TOLERANT : ParquetOptions.defaults();
            return Map.entry("text_matrix_v" + mode.substring(mode.length() - 1) + ".parquet", options);
        }

        @ParameterizedTest
        @ValueSource(strings = {"strict V1", "tolerant V1", "strict V2", "tolerant V2"})
        void testRead(final String mode) {
            final var file = mode(mode);
            final var table = ok(read(file.getKey(), file.getValue(), ScanOptions.defaults()));
            EXPECTED.forEach((name, values) -> assertEquals(values, text(values(table, name)), name));
        }

        @ParameterizedTest
        @ValueSource(strings = {"strict V1", "tolerant V1", "strict V2", "tolerant V2"})
        void testReadBatches(final String mode) {
            final var file = mode(mode);
            final var batches = batches(file.getKey(), 61, file.getValue());
            EXPECTED.forEach((name, values) -> assertEquals(values, text(joined(batches, name)), name));
        }
    }

    @Nested
    class StreamedBatchesMatchAnEagerRead {

        /**
         * streaming_v2: DuckDB V2, three row groups, delta, dictionary and PLAIN columns; strings_v2: DuckDB V2,
         * DELTA_LENGTH_BYTE_ARRAY text; strings_pages: pyarrow, pages of about 64 rows. A batch size of 61 crosses page
         * and row group boundaries.
         */
        @ParameterizedTest
        @ValueSource(strings = {"streaming_v2.parquet", "strings_v2.parquet", "strings_pages.parquet",
                "dictionary_numeric.parquet", "byte_stream_split_nulls.parquet", "booleans_pages.parquet",
                "iris.parquet"})
        void testStreamedBatchesMatchAnEagerRead(final String name) {
            final var whole = ok(read(name));
            final var batches = batches(name, 61, ParquetOptions.defaults());
            assertTrue(batches.size() > 1);
            for (final var column : whole.columns()) {
                final var parts = batches.stream().map(batch -> column(batch, column.name())).toList();
                assertEquals(column.values(), joined(batches, column.name()), column.name());
                for (final var part : parts) {
                    assertEquals(column.type(), part.type(), column.name());
                    assertEquals(column.getClass(), part.getClass(), column.name());
                }
            }
        }
    }

    @Nested
    class ByteStreamSplit {

        private static List<Object> expected(final IntFunction<Object> value) {
            final var out = new ArrayList<Object>();
            for (var i = 0; i < 3000; i++) {
                out.add(i % 11 == 0 ? null : value.apply(i));
            }
            return out;
        }

        /**
         * pyarrow, 3000 rows in pages of 512 bytes, every eleventh row null, all four columns BYTE_STREAM_SPLIT.
         */
        @Test
        void testReadsTypedColumnsWithNullsAcrossPages() {
            final var table = ok(read("byte_stream_split_nulls.parquet"));
            final var columns = new LinkedHashMap<String, List<Object>>();
            columns.put("f32", expected(i -> (double) (float) (i * 0.5)));
            columns.put("f64", expected(i -> i * 1.25 - 7));
            columns.put("i32", expected(i -> (long) (i * 7L - 9000)));
            columns.put("i64", expected(i -> (long) i * 1000003 - 5));
            columns.forEach((name, expected) -> {
                final var column = column(table, name);
                assertTrue(column instanceof IntegerColumn || column instanceof FloatColumn, name);
                assertEquals(expected, column.values(), name);
            });
        }

        @Test
        void testMatchesThePLAINTwinOfEachColumn() {
            final var table = ok(read(DATA + "byte_stream_split_extended.gzip.parquet"));
            for (final var name : List.of("float", "double", "int32", "int64")) {
                assertEquals(values(table, name + "_plain"), values(table, name + "_byte_stream_split"), name);
            }
        }
    }

    @Nested
    class Codecs {

        @Nested
        class ParquetEncodingSupport {

            private static List<Object> first(final String name) {
                return ok(read(DATA + name)).column(0).values();
            }

            /**
             * The cells of a CSV line: quoted text, or null for an empty cell.
             */
            private static List<String> cells(final String line) {
                final var out = new ArrayList<String>();
                var at = 0;
                while (at <= line.length()) {
                    if (at < line.length() && line.charAt(at) == '"') {
                        final var close = line.indexOf('"', at + 1);
                        out.add(line.substring(at + 1, close));
                        at = close + 2;
                    } else {
                        final var comma = line.indexOf(',', at);
                        final var end = comma < 0 ? line.length() : comma;
                        out.add(end == at ? null : line.substring(at, end));
                        at = end + 1;
                    }
                }
                return out;
            }

            @Test
            void testDeltaBinaryPackedRequired() {
                assertEquals(List.of(105L, 104L, 103L, 102L), first("delta_encoding_required_column.parquet")
                        .subList(0, 4));
            }

            @Test
            void testDeltaBinaryPackedOptional() {
                assertEquals(List.of(100L, 99L, 98L, 97L), first("delta_encoding_optional_column.parquet")
                        .subList(0, 4));
            }

            /**
             * Every column against the whole of {@code delta_binary_packed_expect.csv}.
             */
            @Test
            void testDeltaBinaryPackedEveryBitWidthMatchesExpected() throws IOException {
                final var table = ok(read(DATA + "delta_binary_packed.parquet"));
                final var lines = Files.readAllLines(Chunks.root().resolve(DATA + "delta_binary_packed_expect.csv"))
                        .stream().filter(line -> !line.isEmpty()).toList();
                final var names = lines.getFirst().split(",");
                for (var c = 0; c < names.length; c++) {
                    final var expected = new ArrayList<Object>();
                    for (final var line : lines.subList(1, lines.size())) {
                        expected.add(Long.parseLong(line.split(",")[c]));
                    }
                    assertEquals(expected, values(table, names[c]), names[c]);
                }
            }

            @Test
            void testDeltaLengthByteArray() {
                assertEquals(1000, first("delta_length_byte_array.parquet").size());
            }

            @Test
            void testDeltaByteArray() {
                assertEquals(1000, first("delta_byte_array.parquet").size());
            }

            /**
             * Every column against the whole file.
             */
            @Test
            void testAUTF8DeltaByteArrayDecodesToString() throws IOException {
                final var table = ok(read(DATA + "delta_byte_array.parquet"));
                assertEquals(DataType.STRING, table.schema().field("c_first_name").orElseThrow().type());
                final var lines = Files.readAllLines(Chunks.root().resolve(DATA + "delta_byte_array_expect.csv"));
                final var names = cells(lines.getFirst());
                for (var c = 0; c < names.size(); c++) {
                    final var expected = new ArrayList<Object>();
                    for (final var line : lines.subList(1, lines.size())) {
                        expected.add(cells(line).get(c));
                    }
                    assertEquals(expected, values(table, names.get(c)), names.get(c));
                }
            }

            @Test
            void testAUTF8DeltaLENGTHByteArrayDecodesToString() {
                final var table = ok(read(DATA + "delta_length_byte_array.parquet"));
                for (final var field : table.schema().fields()) {
                    if (field.type() == DataType.STRING) {
                        assertInstanceOf(String.class, values(table, field.name()).getFirst(), field.name());
                    }
                }
            }

            @Test
            void testRleBoolean() {
                assertEquals(68, first("rle_boolean_encoding.parquet").size());
            }

            @Test
            void testDictionaryPageOffsetZero() {
                assertEquals(39, first("dict-page-offset-zero.parquet").size());
            }

            @Test
            void testRequiredColumnWithV1PageCRC() {
                assertTrue(first("datapage_v1-uncompressed-checksum.parquet").size() > 0);
            }

            @Test
            void testLegacyFLBAShortPagesFailHardByDefault() {
                failsWith(read(DATA + "fixed_length_byte_array.parquet"), Kind.CORRUPT);
            }

            @Test
            void testLegacyFLBAShortPagesReadWithTolerateTruncatedPages() {
                final var values = ok(read(DATA + "fixed_length_byte_array.parquet", TOLERANT,
                        ScanOptions.defaults())).column(0).values();
                assertEquals(1000, values.size());
                // 1000 as a 4-byte FIXED_LEN_BYTE_ARRAY.
                assertArrayEquals(new byte[]{0, 0, 0x03, (byte) 0xe8}, (byte[]) values.getFirst());
            }
        }
    }

    @Nested
    class CountsFlat extends Counts {

        @Override
        boolean nested() {
            return false;
        }
    }

    @Nested
    class CountsNested extends Counts {

        @Override
        boolean nested() {
            return true;
        }

        @Test
        void testANestedChunksValuesMinus1IsCorruptBothWays() throws IOException {
            corrupt("nested_values_minus", footer -> values(footer, 2, -1));
        }
    }

    @Nested
    class Integrity {

        /**
         * A file whose footer is overstated by {@link Written#overstated}.
         */
        @Test
        void testStreamingReadBatchesPadsIdenticallyToEagerReadWhenTolerated() {
            final var eager = ok(read("written/overstated.parquet", TOLERANT, ScanOptions.defaults()));
            final var streamed = batches("written/overstated.parquet", 3, TOLERANT);
            assertEquals(eager.size(), rows(streamed));
            assertEquals(8, rows(streamed));
            assertEquals(Arrays.asList(1L, 2L, 3L, 4L, 5L, null, null, null), joined(streamed, "i"));
            assertEquals(Arrays.asList(null, null, null), joined(streamed, "d").subList(5, 8));
            // Without tolerance the batches fail as the eager read does.
            try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL,
                    file("written/overstated.parquet"), 3, ScanOptions.defaults())) {
                failsWith(batches.toList().getLast(), Kind.CORRUPT, "Parquet row group truncated: 5 of 8 rows");
            }
        }

        @Nested
        class ResourceLeaksOnFailure {

            @Test
            void testReadingManyCorruptFilesDoesNotExhaustFileDescriptors(@TempDir final Path directory)
                    throws IOException {
                final var bad = directory.resolve("bad.parquet");
                Files.write(bad, new byte[]{0, 1, 2, 3});
                final var location = Location.file(bad.toString());
                for (var i = 0; i < 600; i++) {
                    failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location,
                            ScanOptions.defaults()), Kind.CORRUPT);
                }
            }

            /**
             * Every entry point closes the file on success, failure and stream close.
             */
            @Test
            void testTheInputIsClosedOnEveryPath() {
                final var memory = new MemoryStorage();
                final var good = Location.parse("mem://test/good.parquet").value();
                final var bad = Location.parse("mem://test/bad.parquet").value();
                ok(memory.publish(good, bytes("written/store.parquet")));
                ok(memory.publish(bad, new byte[]{1, 2, 3}));
                final var watched = new FooterTests.Watched(memory);
                final var reader = new ParquetReader(ParquetOptions.defaults());
                ok(reader.read(watched, good, ScanOptions.defaults()));
                failsWith(reader.read(watched, bad, ScanOptions.defaults()), Kind.CORRUPT);
                ok(reader.schema(watched, good, ScanOptions.defaults()));
                failsWith(reader.schema(watched, bad, ScanOptions.defaults()), Kind.CORRUPT);
                failsWith(reader.read(watched, good, ScanOptions.builder().maxRows(1L).build()), Kind.LIMIT);
                try (var batches = reader.batches(watched, bad, 10, ScanOptions.defaults())) {
                    failsWith(batches.toList().getFirst(), Kind.CORRUPT);
                }
                // Read to the end, closed at the end; abandoned after one batch, closed on close.
                try (var batches = reader.batches(watched, good, 10, ScanOptions.defaults())) {
                    assertEquals(1000, batches.mapToInt(batch -> ok(batch).size()).sum());
                    assertEquals(watched.opened.get(), watched.closed.get());
                }
                try (var batches = reader.batches(watched, good, 10, ScanOptions.defaults())) {
                    assertEquals(10, ok(batches.iterator().next()).size());
                    assertEquals(watched.opened.get() - 1, watched.closed.get());
                }
                assertEquals(8, watched.opened.get());
                assertEquals(8, watched.closed.get());
            }
        }
    }

    /**
     * Over every store {@link Stores} gives: memory, local and any configured S3 store. The file is
     * {@code sample(1000)} written in row groups of 300 ({@link Written#store}), copied into the storage. The parallel
     * read is in {@code ConcurrencyTests}.
     */
    @Nested
    class ParquetReadThroughStorage {

        @RegisterExtension
        final Stores stores = new Stores();

        private Storage storage(final String name) {
            return stores.storage(name);
        }

        private Location root(final String name) {
            return stores.root(name);
        }

        private Location stage(final String name, final Storage storage, final String file) {
            final var location = ok(root(name).child("t.parquet"));
            final var output = ok(storage.create(location));
            ok(output.write(bytes(file)));
            ok(output.commit());
            return location;
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testReadReturnsEveryRowAndColumn(final String name) {
            final var storage = storage(name);
            final var table = ok(new ParquetReader(ParquetOptions.defaults()).read(storage,
                    stage(name, storage, "written/store.parquet"), ScanOptions.defaults()));
            assertEquals(1000, table.size());
            assertEquals(999L, values(table, "id").getLast());
            assertEquals(Arrays.asList(null, "n1"), values(table, "name").subList(0, 2));
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testReadBatchesStreamsEveryRow(final String name) {
            final var storage = storage(name);
            final var location = stage(name, storage, "written/store.parquet");
            try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(storage, location, 256,
                    ScanOptions.defaults())) {
                assertEquals(1000, batches.mapToInt(batch -> ok(batch).size()).sum());
            }
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testSchemaReadsOnlyTheFooter(final String name) {
            final var storage = storage(name);
            final var schema = ok(new ParquetReader(ParquetOptions.defaults()).schema(storage,
                    stage(name, storage, "written/store10.parquet"), ScanOptions.defaults()));
            assertEquals(List.of("id", "name"), schema.fields().stream().map(Field::name).toList());
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAWriteRoundTripsThroughTheSameStorage(final String name) {
            final var storage = storage(name);
            final var location = ok(root(name).child("w/out.parquet"));
            ok(new ParquetWriter(ParquetOptions.builder().rows(300).build()).write(storage, location,
                    Written.store(1000)));
            final var table = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, location,
                    ScanOptions.defaults()));
            assertEquals(Written.range(1000), values(table, "id"));
            try (var entries = storage.list(location.parent())) {
                assertEquals(List.of("out.parquet"), entries.map(entry -> ok(entry).location().name()).toList());
            }
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAStreamingWriteThatFailsLeavesNothingBehind(final String name) throws IOException {
            final var storage = storage(name);
            final var location = ok(root(name).child("w/out.parquet"));
            final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(storage, location,
                    Written.store(0).schema()));
            ok(sink.write(Written.store(10)));
            final var drifted = Written.table(List.of(Written.longs("x", DataType.INT32, List.of(1L), true)),
                    Field.of("x", DataType.INT32, false));
            failsWith(sink.write(drifted), Kind.SCHEMA);
            assertTrue(ok(storage.stat(location)).isEmpty());
            // Listings hide temporary files, so look at the disk itself.
            final var parent = Path.of(location.parent().path());
            if (name.equals("local") && Files.isDirectory(parent)) {
                try (var files = Files.list(parent)) {
                    assertEquals(List.of(), files.toList());
                }
            }
            try (var entries = storage.list(root(name), true)) {
                assertEquals(List.of(), entries.toList());
            }
        }

        @Test
        void testAStorageWriteFailureIsReportedAndPublishesNothing() {
            final var storage = new MemoryStorage((operation, location) -> operation == Fault.Operation.COMMIT
                    ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "disk gone"), false))
                    : Optional.empty());
            final var location = Location.parse("mem://t/out.parquet").value();
            failsWith(new ParquetWriter(ParquetOptions.defaults()).write(storage, location, Written.store(10)),
                    Kind.IO, "disk gone");
            assertTrue(ok(storage.stat(location)).isEmpty());
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAMissingFileIsMissing(final String name) {
            failsWith(new ParquetReader(ParquetOptions.defaults()).read(storage(name), ok(root(name).child("none")),
                    ScanOptions.defaults()), Kind.MISSING);
        }

        @ParameterizedTest
        @MethodSource(Stores.NAMES)
        void testAnObjectThatIsNotParquetIsCorrupt(final String name) {
            final var storage = storage(name);
            final var location = ok(root(name).child("bad.parquet"));
            final var output = ok(storage.create(location));
            ok(output.write("not parquet".getBytes(StandardCharsets.UTF_8)));
            ok(output.commit());
            failsWith(new ParquetReader(ParquetOptions.defaults()).read(storage, location, ScanOptions.defaults()),
                    Kind.CORRUPT);
        }
    }

    // reader boundaries report failures as Err

    /**
     * The options are checked before the file is opened, and the counters count each read.
     */
    @Nested
    class Entry {

        @Test
        void testOptionsOutOfRangeAreInvalidBeforeTheFileIsOpened() {
            final var reader = new ParquetReader(ParquetOptions.builder().page(0).build());
            final var missing = Location.parse("mem://test/none.parquet").value();
            final var storage = new MemoryStorage();
            failsWith(reader.read(storage, missing, ScanOptions.defaults()), Kind.INVALID, "ParquetOptions.page");
            failsWith(reader.schema(storage, missing, ScanOptions.defaults()), Kind.INVALID, "ParquetOptions.page");
            try (var batches = reader.batches(storage, missing, 10, ScanOptions.defaults())) {
                failsWith(batches.toList().getFirst(), Kind.INVALID, "ParquetOptions.page");
            }
        }

        @Test
        void testAParsedFooterIsReusedAndTheColumnsReadAreCounted() {
            final var location = file("written/store.parquet");
            final var footers = Counters.current().footers.get();
            final var footer = ok(Reader.parsed(LOCAL, location));
            assertEquals(footers + 1, Counters.current().footers.get());
            final var columns = Counters.current().columns.get();
            final var scan = ScanOptions.builder().projection(List.of("name")).build();
            final var table = ok(Reader.read(LOCAL, location, footer, ParquetOptions.defaults(), scan));
            assertEquals(1000, table.size());
            assertEquals(1, table.width());
            // Four row groups of one selected column, and no second footer parse.
            assertEquals(columns + 4, Counters.current().columns.get());
            ok(Reader.schema(LOCAL, location, footer, ParquetOptions.defaults(), scan));
            try (var batches = Reader.batches(LOCAL, location, footer, ParquetOptions.defaults(), 100, scan)) {
                assertEquals(1000, batches.mapToInt(batch -> ok(batch).size()).sum());
            }
            assertEquals(footers + 1, Counters.current().footers.get());
            assertEquals(columns + 8, Counters.current().columns.get());
            ok(new ParquetReader(ParquetOptions.defaults()).schema(LOCAL, location, scan));
            assertEquals(footers + 2, Counters.current().footers.get());
        }
    }

    /**
     * Every fixture read whole (uncapped), in batches (61 rows, 100,000 for {@code flights-1m}) and for its schema,
     * by default and tolerant, against a reference reader's output over the same files ({@code reads.tsv}, made by
     * a reference script), nested files included: each field with its children, each nested value as its lists and
     * maps. A failure the reference reader reports from its argument checks (prefixed "Invalid argument(s): ") is
     * compared by kind.
     */
    @Nested
    class Fixtures {

        /**
         * A decimal in a fields line: its type and nullability, then its precision and scale.
         */
        private static final Pattern DECIMAL = Pattern.compile("(:decimal:(?:true|false):)([0-9a-z]+:[0-9a-z]+)");

        private static String field(final Field field) {
            final var children = field.children().isEmpty() ? "" : "<" + fields(field.children()) + ">";
            return field.name() + ":" + field.type().label() + ":" + field.nullable() + ":" + field.precision() + ":"
                    + field.scale() + ":" + field.id() + children;
        }

        private static String fields(final List<Field> fields) {
            return String.join(" ", fields.stream().map(Fixtures::field).toList());
        }

        /**
         * The reference reader's message, with this library's enum names and {@link ParquetOptions#tolerate}.
         */
        private static String message(final String message) {
            if (message.startsWith("Invalid argument(s): ")) {
                return "*";
            }
            final var replaced = message.replace("ParquetType.boolean", "BOOLEAN")
                    .replace("tolerateTruncatedPages", "ParquetOptions.tolerate");
            if (replaced.contains("RangeError")) {
                return replaced.substring(0, replaced.indexOf(": RangeError")) + ": the value is outside the range"
                        + " of a DateTime (set ParquetOptions.tolerate to coerce to null)";
            }
            return replaced;
        }

        private static String failure(final String operation, final ErrorDetails error, final String reference) {
            final var text = reference.equals("*") ? "*" : error.message().replace("\t", " ").replace("\n", " ");
            return operation + "\t" + error.kind().name() + "\t" + text;
        }

        private static List<String> values(final Column column) {
            return column.values().stream().map(ColumnTests.Fixtures::text).toList();
        }

        /**
         * This library's lines for one file and mode, in the script's form; {@code reference} holds the script's, and
         * {@code projection} the columns projected, or null.
         */
        private static List<String> lines(final String file, final ParquetOptions options,
                final List<String> projection, final List<String> reference) {
            final var location = Chunks.fixture(file);
            final var reader = new ParquetReader(options);
            final var out = new ArrayList<String>();
            final var expected = reference.stream().map(line -> line.split("\t", -1)).toList();
            final var scan = ScanOptions.builder().projection(projection).build();
            final var schema = reader.schema(LOCAL, location, scan);
            if (schema.ok()) {
                out.add("schema\tOK\t" + fields(schema.value().fields()));
            } else {
                out.add(failure("schema", schema.error(), referenceMessage(expected, "schema")));
            }
            final var uncapped = ScanOptions.builder().maxRows(null).maxBytes(null).projection(projection).build();
            final var table = reader.read(LOCAL, location, uncapped);
            if (table.ok()) {
                out.add("read\tOK\t" + table.value().size() + "\t" + fields(table.value().schema().fields()));
                for (final var column : table.value().columns()) {
                    final var values = values(column);
                    out.add(String.join("\t", "read", "column", column.name(), column.type().label(),
                            String.valueOf(column.nullable()), String.valueOf(values.size()),
                            ColumnTests.Fixtures.hash(values),
                            String.join(" ", values.subList(0, Math.min(3, values.size())))));
                }
            } else {
                out.add(failure("read", table.error(), referenceMessage(expected, "read")));
            }
            final var size = file.endsWith("flights-1m.parquet") ? 100_000 : 61;
            final var tables = new ArrayList<Table>();
            ErrorDetails error = null;
            try (var batches = reader.batches(LOCAL, location, size, scan)) {
                for (final var batch : (Iterable<Result<Table, ErrorDetails>>) batches::iterator) {
                    if (batch.ok()) {
                        tables.add(batch.value());
                    } else {
                        error = batch.error();
                    }
                }
            }
            if (error != null) {
                out.add(failure("batches", error, referenceMessage(expected, "batches")) + "\t" + tables.size());
                return out;
            }
            out.add("batches\tOK\t" + tables.size() + "\t" + rows(tables) + "\t" + size);
            if (tables.isEmpty()) {
                return out;
            }
            for (final var column : tables.getFirst().columns()) {
                final var values = new ArrayList<String>();
                final var types = new LinkedHashSet<String>();
                final var nullable = new LinkedHashSet<String>();
                for (final var batch : tables) {
                    final var part = column(batch, column.name());
                    types.add(part.type().label());
                    nullable.add(String.valueOf(batch.schema().field(column.name()).orElseThrow().nullable()));
                    values.addAll(values(part));
                }
                out.add(String.join("\t", "batches", "column", column.name(), String.join(",", types),
                        String.join(",", nullable), String.valueOf(values.size()), ColumnTests.Fixtures.hash(values)));
            }
            return out;
        }

        /**
         * The script's message for a failed {@code operation}, or "" when it did not fail.
         */
        private static String referenceMessage(final List<String[]> lines, final String operation) {
            for (final var parts : lines) {
                if (parts[0].equals(operation) && !parts[1].equals("OK") && !parts[1].equals("column")) {
                    return message(parts[2]);
                }
            }
            return "";
        }

        /**
         * Whether the file's schema has a group or a repeated column.
         */
        private static boolean nested(final String file) {
            final var footer = Footer.read(LOCAL, Chunks.fixture(file));
            if (!footer.ok()) {
                return false;
            }
            final var schema = footer.value().schema();
            return schema.stream().skip(1).anyMatch(element -> element.children() != null && element.children() > 0
                    || element.repetition() == Repetition.REPEATED);
        }

        /**
         * The lines of {@code file} with DuckDB's INTERVAL column {@code d} read as an interval, where the reference
         * reader reads binary, so its type is this library's and its value lines are left out
         * ({@code format.parquet.IntervalTests} checks them).
         */
        private static List<String> departed(final String file, final List<String> lines) {
            if (!file.equals("duckdb_interval.parquet")) {
                return lines;
            }
            return lines.stream().filter(line -> !line.matches("\\w+\tcolumn\td\t.*"))
                    .map(line -> line.replace(" d:binary:", " d:interval:")).toList();
        }

        /**
         * The script's lines, where each decimal of a nested read's line has the precision and scale of the same
         * decimal in the schema line, the fields of both being the same in the same order.
         */
        private static List<String> decimals(final List<String> lines) {
            final var schema = lines.stream().filter(line -> line.startsWith("schema\tOK\t")).findFirst();
            if (schema.isEmpty()) {
                return lines;
            }
            final var declared = new ArrayList<String>();
            final var matcher = DECIMAL.matcher(schema.get());
            while (matcher.find()) {
                declared.add(matcher.group(2));
            }
            return lines.stream().map(line -> {
                if (!line.startsWith("read\tOK\t")) {
                    return line;
                }
                final var found = DECIMAL.matcher(line);
                final var out = new StringBuilder();
                var index = 0;
                while (found.find()) {
                    final var replacement = index < declared.size() ? declared.get(index) : found.group(2);
                    found.appendReplacement(out, Matcher.quoteReplacement(found.group(1) + replacement));
                    index++;
                }
                found.appendTail(out);
                return index == declared.size() ? out.toString() : line;
            }).toList();
        }

        /**
         * A line of the script with the reference reader's message translated.
         */
        private static String expected(final String line) {
            final var parts = line.split("\t", -1);
            if (parts.length < 3 || parts[1].equals("OK") || parts[1].equals("column")) {
                return line;
            }
            parts[2] = message(parts[2]);
            return String.join("\t", parts);
        }

        @Test
        void testEveryFileReads() throws IOException {
            final var lines = Files.readAllLines(Chunks.root().resolve("reads.tsv"), StandardCharsets.UTF_8);
            final var grouped = new LinkedHashMap<String, List<String>>();
            for (final var line : lines) {
                final var parts = line.split("\t", 3);
                grouped.computeIfAbsent(parts[0] + "\t" + parts[1], key -> new ArrayList<>()).add(parts[2]);
            }
            final var differences = new ArrayList<String>();
            var flat = 0;
            var nested = 0;
            for (final var entry : grouped.entrySet()) {
                final var key = entry.getKey().split("\t");
                final var file = key[0];
                final var options = key[1].equals("tolerate") ? TOLERANT : ParquetOptions.defaults();
                // A nested file is also read with every leaf projected: INVALID, a dotted leaf not being a column.
                final var projection = key[1].equals("projected")
                        ? Converter.leaves(Footer.read(LOCAL, Chunks.fixture(file)).value().schema()).stream()
                                .map(leaf -> Tree.name(leaf.name())).toList()
                        : null;
                final var reference = entry.getValue();
                final var actual = lines(file, options, projection, reference);
                if (nested(file)) {
                    nested++;
                } else {
                    flat++;
                }
                final var expected = departed(file, decimals(reference.stream().map(Fixtures::expected).toList()));
                if (!expected.equals(departed(file, actual))) {
                    differences.add(file + " " + key[1] + "\n  expected " + String.join("\n           ", expected)
                            + "\n  actual   " + String.join("\n           ", actual));
                }
            }
            assertEquals("", String.join("\n", differences));
            assertEquals(2255, lines.size());
            assertTrue(flat > 100, "flat " + flat);
            assertTrue(nested > 30, "nested " + nested);
        }
    }
}
