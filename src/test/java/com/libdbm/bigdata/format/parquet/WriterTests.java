package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnIndex;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnOrder;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.DecimalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimeType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.SortingColumn;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link ParquetWriter}: the writer's options and encodings, checksums, integrity, LogicalType writes, definition
 * levels, delta encoding, streaming writes and streamed nulls, concurrent writes, never writing a corrupt file,
 * crash-safe writes, time formats and the public codec; and the bytes written against the reference writer's output
 * for the same tables ({@code written/}). A stream of DataFrames is written by
 * {@link DataFrame#write(Storage, Location, Stream, ParquetOptions)}.
 */
class WriterTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    private static Result<Void, ErrorDetails> write(final Location location, final Table table,
            final ParquetOptions options) {
        return new ParquetWriter(options).write(LOCAL, location, table);
    }

    private static Result<Void, ErrorDetails> write(final Location location, final Table table) {
        return write(location, table, ParquetOptions.defaults());
    }

    private static Result<Void, ErrorDetails> stream(final Location location, final ParquetOptions options,
            final Table... batches) {
        return new ParquetWriter(options).write(LOCAL, location, Stream.of(batches).map(Result::ok));
    }

    /**
     * A streamed write of a frame over each of {@code batches}.
     */
    private static Result<Void, ErrorDetails> frames(final Location location, final ParquetOptions options,
            final Table... batches) {
        return DataFrame.write(LOCAL, location, Stream.of(batches).map(batch -> Result.ok(DataFrame.of(batch))),
                options);
    }

    private static Table read(final Location location) {
        return read(location, ParquetOptions.defaults());
    }

    private static Table read(final Location location, final ParquetOptions options) {
        return ok(new ParquetReader(options).read(LOCAL, location, ScanOptions.defaults()));
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    private static FileMetaData footer(final Location location) {
        return ok(Reader.footer(LOCAL, location));
    }

    /**
     * A double statistic's raw bits.
     */
    private static long bits(final byte[] bytes) {
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getLong();
    }

    private static Table table(final List<Column> columns, final Field... fields) {
        return Written.table(columns, fields);
    }

    private static Column longs(final String name, final DataType type, final List<Long> values,
            final boolean nullable) {
        return Written.longs(name, type, values, nullable);
    }

    /**
     * A boxed column: what a mistyped literal produces, holding any value under any declared type.
     */
    private static Column boxed(final String name, final DataType type, final List<?> values,
            final boolean nullable) {
        return ok(ListColumn.of(name, type, values, nullable));
    }

    /**
     * The sample table: 500 ids from 1,000,000, names of seven kinds, alternating flags.
     */
    private static Table sample() {
        return table(List.of(longs("id", DataType.INT32, LongStream.range(0, 500).map(i -> 1000000 + i).boxed()
                .toList(), false),
                ok(StringColumn.of("name", IntStream.range(0, 500).mapToObj(i -> "item_" + i % 7).toList(), false)),
                boxed("flag", DataType.BOOLEAN, IntStream.range(0, 500).mapToObj(i -> i % 2 == 0).toList(), false)),
                Field.of("id", DataType.INT32, false), Field.of("name", DataType.STRING, false),
                Field.of("flag", DataType.BOOLEAN, false));
    }

    /**
     * {@code count} int64 ids from {@code start} and their names, both required.
     */
    private static Table ids(final int start, final int count) {
        final var names = IntStream.range(0, count).mapToObj(i -> "n" + (start + i)).toList();
        return table(List.of(longs("id", DataType.INT64, LongStream.range(start, start + count).boxed().toList(),
                false), ok(StringColumn.of("name", names, false))),
                Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, false));
    }

    private static Table ints(final String name, final DataType type, final List<Long> values) {
        return table(List.of(longs(name, type, values, false)), Field.of(name, type, false));
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    /**
     * A column of +0.0 and -0.0, in either order, writes its chunk statistics and its
     * column index with the min -0.0 and the max +0.0, as the Parquet spec asks of a writer.
     */
    @Test
    void testAFloatColumnsZerosWriteAMinOfMinusZeroAndAMaxOfPlusZero() throws IOException {
        for (final var zeros : List.of(List.of(0.0, -0.0), List.of(-0.0, 0.0))) {
            final var location = at("zeros.parquet");
            final var rows = zeros.stream().map(value -> Map.<String, Object>of("x", value)).toList();
            ok(write(location, ok(Table.rows("t", rows, new Schema(List.of(Field.of("x", DataType.FLOAT64,
                    false)))))));
            final var chunk = footer(location).groups().getFirst().columns().getFirst();
            final var stats = chunk.metadata().statistics();
            assertEquals(Double.doubleToRawLongBits(-0.0), bits(stats.minValue()), zeros.toString());
            assertEquals(Double.doubleToRawLongBits(0.0), bits(stats.maxValue()), zeros.toString());
            final var bytes = Files.readAllBytes(Path.of(location.path()));
            final var index = ColumnIndex.read(new CompactReader(bytes, chunk.columnIndexOffset().intValue(),
                    chunk.columnIndexLength()));
            assertEquals(Double.doubleToRawLongBits(-0.0), bits(index.mins().getFirst()), zeros.toString());
            assertEquals(Double.doubleToRawLongBits(0.0), bits(index.maxes().getFirst()), zeros.toString());
        }
    }

    /**
     * The files in the temporary directory whose names end with {@code .tmp}.
     */
    private List<Path> temps() {
        try (var files = Files.list(directory)) {
            return files.filter(path -> path.toString().endsWith(".tmp")).toList();
        } catch (final IOException error) {
            throw new IllegalStateException(error);
        }
    }

    @Test
    void testAnUnwritableDestinationIsKindIOAndLeavesNoFile() throws IOException {
        // A directory where the file should go cannot be replaced by the write.
        final var target = Files.createDirectory(directory.resolve("out"));
        failsWith(write(Location.file(target.toString()), ok(Table.rows("t", List.of(Map.of("id", 1L))))), Kind.IO);
        assertEquals(List.of(), temps());
    }

    @Test
    void testAValueItsColumnTypeWouldTruncateIsKindInvalid() {
        // Boxed, so the declared int32 is not checked against the values.
        final var wide = table(List.of(boxed("n", DataType.INT32, List.of(1L << 40), false)),
                Field.of("n", DataType.INT32, false));
        final var location = at("wide.parquet");
        failsWith(write(location, wide), Kind.INVALID);
        assertFalse(Files.exists(Path.of(location.path())));
    }

    /**
     * A Parquet codec is chosen without an internal import: the codec is public API.
     */
    @Test
    void testAParquetCodecIsChosenWithoutASrcImport() {
        final var location = at("codec.parquet");
        ok(write(location, Written.ids(2), ParquetOptions.builder().compression(ParquetCompression.ZSTD).build()));
        assertEquals(2, read(location).size());
    }

    @Test
    void testTheSortOrderIsWrittenIntoEachRowGroupByLeaf() {
        final var location = at("sorted.parquet");
        final var options = ParquetOptions.builder().rows(200).sorting(List.of(new ParquetSort("name", true, false),
                new ParquetSort("id", false, true))).build();
        ok(write(location, sample(), options));
        final var footer = footer(location);
        assertEquals(3, footer.groups().size());
        final var names = sample().schema().fields().stream().map(Field::name).toList();
        for (final var group : footer.groups()) {
            assertEquals(List.of(new SortingColumn(names.indexOf("name"), true, false),
                    new SortingColumn(names.indexOf("id"), false, true)), group.sorting());
        }
        assertEquals(500, read(location).size());
        // None asked for, none written.
        ok(write(location, sample()));
        assertNull(footer(location).groups().getFirst().sorting());
    }

    @Test
    void testASortOnANestedLeafNamesItsIndex() {
        final var point = Field.nested("p", DataType.STRUCT, List.of(Field.of("x", DataType.INT64),
                Field.of("y", DataType.INT64)));
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), point));
        final var rows = List.<Map<String, Object>>of(Map.of("id", 1L, "p", Map.of("x", 1L, "y", 2L)));
        final var location = at("nested.parquet");
        ok(write(location, ok(Table.rows("t", rows, schema)), ParquetOptions.builder().sorting(List.of(
                new ParquetSort("p.y", false, false))).build()));
        assertEquals(List.of(new SortingColumn(2, false, false)), footer(location).groups().getFirst().sorting());
    }

    @Test
    void testASortOnAColumnTheFileLacksIsInvalidAndWritesNothing() {
        final var location = at("unsorted.parquet");
        failsWith(write(location, sample(), ParquetOptions.builder().sorting(List.of(new ParquetSort("missing", false,
                false))).build()), Kind.INVALID, "ParquetOptions.sorting names \"missing\", which is not a column");
        assertFalse(Files.exists(Path.of(location.path())));
        // A struct is not a leaf.
        final var point = Field.nested("p", DataType.STRUCT, List.of(Field.of("x", DataType.INT64)));
        final var nested = ok(Table.rows("t", List.<Map<String, Object>>of(Map.of("p", Map.of("x", 1L))),
                new Schema(List.of(point))));
        failsWith(write(location, nested, ParquetOptions.builder().sorting(List.of(new ParquetSort("p", false,
                false))).build()), Kind.INVALID);
    }

    @Test
    void testTheZSTDLevelIsTheOneAskedFor() throws IOException {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 50_000; i++) {
            rows.add(Map.of("s", "row " + (i % 977) + " of the table " + (i % 13)));
        }
        final var table = ok(Table.rows("t", rows));
        final var low = at("low.parquet");
        final var high = at("high.parquet");
        final var options = ParquetOptions.builder().compression(ParquetCompression.ZSTD).indexes(false);
        ok(write(low, table, options.level(1).build()));
        ok(write(high, table, options.level(19).build()));
        assertEquals(table.rows(), read(low).rows());
        assertEquals(table.rows(), read(high).rows());
        final var sizes = List.of(Files.size(Path.of(low.path())), Files.size(Path.of(high.path())));
        assertTrue(sizes.get(1) < sizes.getFirst(), "level 19 against level 1: " + sizes);
        failsWith(write(at("bad.parquet"), table, options.level(23).build()), Kind.INVALID);
    }

    @Nested
    class Writer {

        @ParameterizedTest
        @EnumSource(ParquetCompression.class)
        void testRoundTripsATableWithCodecCompression(final ParquetCompression codec) {
            final var location = at("out_" + codec + ".parquet");
            ok(write(location, sample(), ParquetOptions.builder().compression(codec).build()));
            final var table = read(location);
            assertEquals(500, table.size());
            assertEquals(1000000L, values(table, "id").getFirst());
            assertEquals("item_0", values(table, "name").getFirst());
            assertEquals(true, values(table, "flag").getFirst());
            final var sum = values(table, "id").stream().mapToLong(value -> (Long) value).sum();
            assertEquals(500L * 1000000 + (499 * 500) / 2, sum);
        }

        @Test
        void testRoundTripsNonASCIIUTF8Strings() {
            final var location = at("utf8.parquet");
            final var values = List.of("café", "naïve", "日本語", "emoji😀", "ascii");
            ok(write(location, table(List.of(ok(StringColumn.of("s", values, false))),
                    Field.of("s", DataType.STRING, false))));
            assertEquals(values, values(read(location), "s"));
        }

        /**
         * Each {@link ParquetWriter#open} is its own {@link ParquetWriter.Sink}, so two writes are independent and the
         * second cannot disturb the first.
         */
        @Test
        void testOpenRejectsReEntryWhileAWriteIsLive() {
            final var location = at("reopen.parquet");
            final var writer = new ParquetWriter(ParquetOptions.defaults());
            final var first = ok(writer.open(LOCAL, location, sample().schema()));
            final var second = ok(writer.open(LOCAL, location, sample().schema()));
            second.abort();
            ok(first.write(sample()));
            ok(first.close());
            assertEquals(500, read(location).size());
            assertEquals(List.of(), temps());
        }

        @Test
        void testAWriterInstanceCanBeReusedWithoutCorruptingMetadata() {
            final var location = at("reuse.parquet");
            final var writer = new ParquetWriter(ParquetOptions.defaults());
            ok(writer.write(LOCAL, location, sample()));
            ok(writer.write(LOCAL, location, sample()));
            assertEquals(500, read(location).size());
        }

        /**
         * Every column takes one encoding path, and these lock in what that path must keep: nulls in place, int16
         * widened to INT32, DELTA and PLAIN, and page and row-group splits.
         */
        @Nested
        class TypedNumericWritePath {

            @Test
            void testNullableNumericsRoundTripWithEdgeInteriorNulls() {
                final var n = 600;
                final var ints = new ArrayList<Long>();
                final var doubles = new ArrayList<Double>();
                final var shorts = new ArrayList<Long>();
                for (var i = 0; i < n; i++) {
                    ints.add(i == 0 || i == n - 1 || i == 300 ? null : i * 7L - 100);
                    doubles.add(i == 1 || i == n - 1 ? null : i * 1.5 - 3.25);
                    shorts.add(i == 0 ? null : (long) (i % 50) - 25);
                }
                final var location = at("typed_nulls.parquet");
                ok(write(location, table(List.of(longs("a", DataType.INT64, ints, true),
                        ok(FloatColumn.of("b", DataType.FLOAT64, doubles)), longs("c", DataType.INT16, shorts, true)),
                        Field.of("a", DataType.INT64, true), Field.of("b", DataType.FLOAT64, true),
                        Field.of("c", DataType.INT16, true))));
                final var back = read(location);
                assertEquals(ints, values(back, "a"));
                assertEquals(doubles, values(back, "b"));
                assertEquals(shorts, values(back, "c"));
            }

            @Test
            void testStreamingConcatenatesTypedRowGroupSlices() {
                final var batches = List.of(Written.streamed(0), Written.streamed(1000), Written.streamed(2000));
                final var location = at("typed_stream.parquet");
                // Row groups of 100 rows from batches of 90, so each group joins slices across a batch boundary.
                ok(stream(location, ParquetOptions.builder().rows(100).build(), batches.toArray(Table[]::new)));
                final var back = read(location);
                assertEquals(270, back.size());
                assertEquals(batches.stream().flatMap(batch -> values(batch, "a").stream()).toList(),
                        values(back, "a"));
                assertEquals(batches.stream().flatMap(batch -> values(batch, "b").stream()).toList(),
                        values(back, "b"));
            }

            @Test
            void testTypedEncodingSpansMultiplePages() {
                // More than SIZE / 8 (131,072) values in one row group, so the column splits into pages.
                final var n = 200000;
                final var ints = LongStream.range(0, n).map(i -> i * 3 - 500).boxed().toList();
                final var doubles = IntStream.range(0, n).mapToObj(i -> i * 0.25).toList();
                final var location = at("typed_pages.parquet");
                ok(write(location, table(List.of(longs("a", DataType.INT64, ints, false),
                        ok(FloatColumn.of("b", DataType.FLOAT64, doubles, false))),
                        Field.of("a", DataType.INT64, false), Field.of("b", DataType.FLOAT64, false)),
                        ParquetOptions.builder().rows(300000).build()));
                final var back = read(location);
                assertEquals(n, back.size());
                for (final var i : List.of(0, 131071, 131072, 199999)) {
                    assertEquals(ints.get(i), back.column("a").value().orElseThrow().value(i));
                    assertEquals(doubles.get(i), back.column("b").value().orElseThrow().value(i));
                }
            }
        }

        @Nested
        class WriterOptionsValidation {

            /**
             * Every entry point reports it before creating a file.
             */
            @Test
            void testAnUnsupportedMetadataVersionIsRejected() {
                final var location = at("v3.parquet");
                final var writer = new ParquetWriter(ParquetOptions.builder().version(3).build());
                failsWith(writer.write(LOCAL, location, sample()), Kind.INVALID, "ParquetOptions.version");
                failsWith(writer.write(LOCAL, location, Stream.of(Result.ok(sample()))), Kind.INVALID);
                failsWith(writer.open(LOCAL, location, sample().schema()), Kind.INVALID);
                assertFalse(Files.exists(directory.resolve("v3.parquet")));
                assertEquals(List.of(), temps());
            }

            @Test
            void testVersions1And2WriteAndReadBack() {
                for (final var version : List.of(1, 2)) {
                    final var location = at("v" + version + ".parquet");
                    ok(write(location, sample(), ParquetOptions.builder().version(version).build()));
                    assertEquals(500, read(location).size());
                    assertEquals(version, footer(location).version());
                }
            }

            @Test
            void testWriteStatisticsFalseDropsStatsOnNestedLeafColumns() {
                final var off = at("nostats.parquet");
                ok(write(off, Written.requiredStruct(), ParquetOptions.builder().statistics(false).build()));
                assertTrue(footer(off).groups().getFirst().columns().stream()
                        .allMatch(chunk -> chunk.metadata().statistics() == null),
                        "nested leaf columns carry no stats");
                final var on = at("stats.parquet");
                ok(write(on, Written.requiredStruct()));
                assertTrue(footer(on).groups().getFirst().columns().stream()
                        .anyMatch(chunk -> chunk.metadata().statistics() != null), "the default keeps nested stats");
            }
        }

        /**
         * A fixed-width encoder must never truncate: a column's declared type is no guarantee of its values, so the
         * writer checks each one.
         */
        @Nested
        class FixedWidthEncodersRejectOutOfRangeValues {

            /**
             * A column that lies: declared {@code type}, holding {@code values} boxed.
             */
            private Table lying(final DataType type, final List<Long> values) {
                return table(List.of(boxed("v", type, values, false)), Field.of("v", type, false));
            }

            @Test
            void testAnInt32ColumnHolding2To31ThrowsInsteadOfTruncating() {
                failsWith(write(at("wide32.parquet"), lying(DataType.INT32, List.of(2147483648L))), Kind.INVALID,
                        "Parquet INT32 cannot hold 2147483648; the column is declared int32 but carries a wider value "
                                + "(writing it would truncate to -2147483648)");
                assertEquals(List.of(), temps());
            }

            @Test
            void testAnInt32ColumnHoldingMinus2To31Minus1Throws() {
                failsWith(write(at("narrow32.parquet"), lying(DataType.INT32, List.of(-2147483649L))), Kind.INVALID);
            }

            @Test
            void testInt32BoundaryValuesStillWriteAndRoundTrip() {
                final var location = at("bound32.parquet");
                ok(write(location, lying(DataType.INT32, List.of(2147483647L, -2147483648L, 0L))));
                assertEquals(List.of(2147483647L, -2147483648L, 0L), values(read(location), "v"));
            }

            @Test
            void testAGenuineInt64ColumnRoundTripsPast2To31() {
                final var location = at("wide64.parquet");
                ok(write(location, lying(DataType.INT64, List.of(2147483648L, Long.MAX_VALUE))));
                assertEquals(List.of(2147483648L, Long.MAX_VALUE), values(read(location), "v"));
            }

            /**
             * Every encoding is checked, without PLAIN pages or statistics.
             */
            @Test
            void testEveryEncodingRefusesAWideInt32WithoutStatistics() {
                final var options = ParquetOptions.builder().statistics(false).build();
                // One value is DELTA_BINARY_PACKED, two equal ones a dictionary.
                failsWith(write(at("delta.parquet"), lying(DataType.INT32, List.of(1L << 40)), options),
                        Kind.INVALID, "Parquet INT32 cannot hold 1099511627776");
                failsWith(write(at("dictionary.parquet"), lying(DataType.INT32, List.of(1L << 40, 1L << 40)),
                        options), Kind.INVALID);
            }

            /**
             * A value of the wrong class is INVALID.
             */
            @Test
            void testAValueOfTheWrongClassIsInvalid() {
                failsWith(write(at("text.parquet"), table(List.of(boxed("v", DataType.INT64, List.of("x"), false)),
                        Field.of("v", DataType.INT64, false))), Kind.INVALID,
                        "Column v of type int64 holds a String where it needs a integer");
                failsWith(write(at("date.parquet"), table(List.of(boxed("v", DataType.DATE, List.of(1L), false)),
                        Field.of("v", DataType.DATE, false))), Kind.INVALID, "A date value must be a Instant");
                assertEquals(List.of(), temps());
            }
        }

        /**
         * Integers default to DELTA_BINARY_PACKED; zigzag and the deltas must survive int64's extremes.
         */
        @Nested
        class Int64ExtremesSurviveDELTABINARYPACKED {

            private List<Object> trip(final String name, final Long... values) {
                final var location = at(name + ".parquet");
                ok(write(location, table(List.of(longs("v", DataType.INT64, List.of(values), false)),
                        Field.of("v", DataType.INT64, false))));
                return values(read(location), "v");
            }

            @Test
            void testALoneInt64MaxRoundTrips() {
                assertEquals(List.of(Long.MAX_VALUE), trip("max", Long.MAX_VALUE));
            }

            @Test
            void testALoneInt64MinRoundTrips() {
                assertEquals(List.of(Long.MIN_VALUE), trip("min", Long.MIN_VALUE));
            }

            @Test
            void testADeltaSpanningTheFullInt64RangeRoundTrips() {
                assertEquals(List.of(Long.MIN_VALUE, Long.MAX_VALUE), trip("span", Long.MIN_VALUE, Long.MAX_VALUE));
            }

            @Test
            void testValuesEitherSideOf2To62RoundTrip() {
                final var v = 1L << 62;
                assertEquals(List.of(v - 1, v, v + 1), trip("p62", v - 1, v, v + 1));
            }

            @Test
            void testADescendingInt64SequenceRoundTrips() {
                assertEquals(List.of(Long.MAX_VALUE, 0L, -5L), trip("desc", Long.MAX_VALUE, 0L, -5L));
            }

            @Test
            void testABlockWhoseSpreadExceeds2To63RoundTrips() {
                assertEquals(List.of(0L, Long.MAX_VALUE, 0L), trip("spread", 0L, Long.MAX_VALUE, 0L));
            }

            @Test
            void testAlternatingInt64ExtremesRoundTrip() {
                final var values = new Long[]{Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE};
                assertEquals(List.of(values), trip("alt", values));
            }

            @Test
            void testASpreadOfExactly2To62RoundTrips() {
                final var v = 1L << 62;
                assertEquals(List.of(0L, v, 0L), trip("sp62", 0L, v, 0L));
            }

            @Test
            void testAWideSpreadInsideALongerBlockRoundTrips() {
                final var values = LongStream.concat(LongStream.concat(LongStream.range(0, 40),
                        LongStream.of(Long.MAX_VALUE)), LongStream.range(0, 40).map(i -> -i)).boxed()
                        .toArray(Long[]::new);
                assertEquals(List.of(values), trip("long", values));
            }
        }

        @Nested
        class ExtendedTypes {

            private List<Object> trip(final Field field, final List<Object> data) {
                final var location = at(field.name() + ".parquet");
                ok(write(location, table(List.of(boxed(field.name(), field.type(), data, true)), field)));
                return values(read(location), field.name());
            }

            @Test
            void testDateRoundTripsAsDateTime() {
                final var values = Arrays.<Object>asList(Instant.parse("2021-05-01T00:00:00Z"), null,
                        Instant.parse("1990-01-01T00:00:00Z"));
                assertEquals(values, trip(Field.of("d", DataType.DATE), values));
            }

            @Test
            void testTimestampRoundTripsAtMicrosecondPrecision() {
                final var values = Arrays.<Object>asList(Instant.parse("2021-03-15T10:30:15.123456Z"), null);
                final var got = trip(Field.of("ts", DataType.TIMESTAMP), values);
                assertEquals(values, got);
                assertEquals(123456000, ((Instant) got.getFirst()).getNano());
            }

            @ParameterizedTest
            @ValueSource(ints = {9, 18, 38})
            void testDecimalPrecisionRoundTripsAsBigInt(final int precision) {
                final var values = new ArrayList<Object>(Arrays.asList(BigInteger.valueOf(12345),
                        BigInteger.valueOf(-99), null));
                if (precision == 38) {
                    values.add(new BigInteger("12345678901234567890123456789"));
                }
                final var location = at("dec" + precision + ".parquet");
                ok(write(location, table(List.of(boxed("v", DataType.DECIMAL, values, true)),
                        Field.decimal("v", precision, 2))));
                final var back = read(location);
                assertEquals(values, values(back, "v"));
                assertEquals(2, back.schema().field("v").orElseThrow().scale());
                assertEquals(precision, back.schema().field("v").orElseThrow().precision());
            }

            /**
             * An unscaled decimal its layout cannot hold is INVALID.
             */
            @Test
            void testAnUnscaledDecimalTooWideForItsLayoutIsInvalid() {
                failsWith(write(at("wide.parquet"), table(List.of(boxed("v", DataType.DECIMAL,
                        List.of(BigInteger.ONE.shiftLeft(70)), true)), Field.decimal("v", 18, 0))), Kind.INVALID);
                failsWith(write(at("wider.parquet"), table(List.of(boxed("v", DataType.DECIMAL,
                        List.of(BigInteger.ONE.shiftLeft(200)), true)), Field.decimal("v", 38, 0))), Kind.INVALID);
            }
        }
    }

    /**
     * The writing tests of 'thrift LogicalType writes'; the structure round trips are in {@code ThriftTests}.
     */
    @Nested
    class ThriftLogicalTypeWrites {

        @Test
        void testTheWriterRecordsATypeDefinedOrderForEachLeaf() {
            final var location = at("t.parquet");
            final var row = new LinkedHashMap<String, Object>();
            row.put("i", 1L);
            row.put("s", "a");
            row.put("d", 0.5);
            row.put("b", true);
            ok(write(location, ok(Table.rows("t", List.of(row)))));
            final var orders = footer(location).orders();
            assertEquals(4, orders.size());
            assertTrue(orders.stream().allMatch(ColumnOrder::typed));
        }

        @Test
        void testTheWriterAnnotatesStringsDecimalsDatesAndTimestamps() {
            final var location = at("t.parquet");
            final var instant = Instant.parse("2024-01-02T03:04:05Z");
            ok(write(location, table(List.of(ok(StringColumn.of("s", List.of("x"))),
                    boxed("d", DataType.DECIMAL, List.of(BigInteger.valueOf(150)), true),
                    boxed("day", DataType.DATE, List.of(Instant.parse("2024-01-02T00:00:00Z")), true),
                    boxed("ts", DataType.TIMESTAMP, List.of(instant), true)),
                    Field.of("s", DataType.STRING), Field.decimal("d", 10, 2), Field.of("day", DataType.DATE),
                    Field.of("ts", DataType.TIMESTAMP))));
            final var table = read(location);
            final var elements = new LinkedHashMap<String, SchemaElement>();
            footer(location).schema().stream().skip(1).forEach(element -> elements.put(element.name(), element));
            assertEquals(Tag.STRING, elements.get("s").logical());
            assertEquals(new DecimalType(2, 10), elements.get("d").logical());
            assertEquals(Tag.DATE, elements.get("day").logical());
            assertEquals(new TimestampType(true, TimeUnit.MICROS), elements.get("ts").logical());
            // The legacy annotations stay for older readers.
            assertEquals(ConvertedType.TIMESTAMP_MICROS, elements.get("ts").converted());
            assertEquals(instant, values(table, "ts").getFirst());
            assertEquals("1.50", table.row(0).get("d").toString());
        }

        /**
         * A field marked LOCAL, as Iceberg's {@code timestamp} is, is a wall-clock timestamp, read back at UTC.
         */
        @Test
        void testATimestampMarkedLocalIsNotAdjustedToUTC() {
            final var location = at("t.parquet");
            final var instant = Instant.parse("2024-01-02T03:04:05Z");
            final var local = Field.of("ts", DataType.TIMESTAMP).withMetadata(Map.of(ParquetWriter.LOCAL, true));
            ok(write(location, table(List.of(boxed("ts", DataType.TIMESTAMP, List.of(instant), true)), local)));
            final var element = footer(location).schema().get(1);
            assertEquals(new TimestampType(false, TimeUnit.MICROS), element.logical());
            // TIMESTAMP_MICROS implies UTC, so it is left out.
            assertNull(element.converted());
            assertEquals(instant, values(read(location), "ts").getFirst());
        }

        /**
         * For Iceberg's {@code uuid}: a STRING field marked UUID, at the top level or nested, is written as
         * the UUID logical type over a 16-byte fixed-length byte array, from its text in either case, and read back
         * as the UUID.
         */
        @Test
        void testAStringMarkedUUIDIsWrittenAsSixteenBytes() {
            final var location = at("u.parquet");
            final var text = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
            final var marked = Map.<String, Object>of(ParquetWriter.UUID, true);
            final var u = Field.of("u", DataType.STRING).withMetadata(marked);
            final var list = Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.STRING)
                    .withMetadata(marked)));
            ok(write(location, table(List.of(ok(StringColumn.of("u", Arrays.asList(text.toUpperCase(), null),
                    true)), boxed("l", DataType.LIST, List.of(List.of(text), List.of()), true)), u, list)));
            final var elements = footer(location).schema();
            for (final var element : List.of(elements.get(1), elements.get(4))) {
                assertEquals(ParquetType.FIXED_LEN_BYTE_ARRAY, element.type());
                assertEquals(16, element.length());
                assertEquals(Tag.UUID, element.logical());
                assertNull(element.converted());
            }
            // Read back as the UUID.
            final var table = read(location);
            assertEquals(UUID.fromString(text), values(table, "u").getFirst());
            assertNull(values(table, "u").getLast());
            assertEquals(UUID.fromString(text), ((List<?>) values(table, "l").getFirst()).getFirst());
        }

        @Test
        void testAValueOfAUUIDFieldThatIsNotAUUIDIsInvalid() {
            final var u = Field.of("u", DataType.STRING).withMetadata(Map.of(ParquetWriter.UUID, true));
            for (final var text : List.of("nope", "f79c3e09-677c-4bbd-a479-3f349cb785e", "1-1-1-1-1",
                    "f79c3e09+677c-4bbd-a479-3f349cb785e7")) {
                failsWith(write(at("bad.parquet"), table(List.of(ok(StringColumn.of("u", List.of(text), true))),
                        u)), Kind.INVALID, "Column u holds \"" + text + "\", which is not a UUID");
            }
        }
    }

    /**
     * Page CRC32s are written when {@code checksums} is set and verified when {@code verify} is set.
     */
    @Nested
    class Checksums {

        private Location written() {
            final var location = at("crc.parquet");
            final var ids = LongStream.range(0, 20000).boxed().toList();
            final var names = IntStream.range(0, 20000).mapToObj(i -> "item_" + i % 11).toList();
            ok(write(location, table(List.of(longs("id", DataType.INT32, ids, false),
                    ok(StringColumn.of("name", names, false))),
                    Field.of("id", DataType.INT32, false), Field.of("name", DataType.STRING, false)),
                    ParquetOptions.builder().checksums(true).build()));
            return location;
        }

        @Test
        void testRoundTripsWithChecksumsWrittenAndVerified() {
            final var table = read(written(), ParquetOptions.builder().verify(true).build());
            assertEquals(20000, table.size());
            assertEquals(19999L, values(table, "id").getLast());
            assertEquals("item_0", values(table, "name").getFirst());
        }

        @Test
        void testACorruptedPageIsRejectedWhenVerifyChecksumsIsOn() throws IOException {
            final var location = written();
            final var path = Path.of(location.path());
            // A byte inside the first column's stored page (bytes 4 to 83, its header about 20), past its header and far
            // from the footer. Byte 1000 would not do: in this 1,043-byte file it lies in the footer, or, with page
            // indexes, in an index an unfiltered read never opens.
            final var bytes = Files.readAllBytes(path);
            bytes[60] ^= (byte) 0xFF;
            Files.write(path, bytes);
            failsWith(new ParquetReader(ParquetOptions.builder().verify(true).build()).read(LOCAL, location,
                    ScanOptions.defaults()), Kind.CORRUPT);
        }

        /**
         * The last byte of the first column's one page, which only its CRC can catch.
         */
        @Test
        void testACorruptedPageFailsItsCRC() throws IOException {
            final var location = written();
            final var path = Path.of(location.path());
            final var chunk = footer(location).groups().getFirst().columns().getFirst().metadata();
            final var bytes = Files.readAllBytes(path);
            bytes[(int) (chunk.dataOffset() + chunk.compressed() - 1)] ^= 1;
            Files.write(path, bytes);
            failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()),
                    Kind.CORRUPT, "Parquet page CRC mismatch");
        }

        @Test
        void testVerifyChecksumsOffIgnoresAPresentCRC() {
            assertEquals(20000, read(written(), ParquetOptions.builder().verify(false).build()).size());
        }
    }

    /**
     * The writing halves of 'integrity'.
     */
    @Nested
    class Integrity {

        private Table sample() {
            final var names = IntStream.range(0, 5000).mapToObj(i -> "n" + i).toList();
            return table(List.of(longs("id", DataType.INT64, Written.range(5000), false),
                    ok(StringColumn.of("name", names, false))),
                    Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, false));
        }

        @Nested
        class Checksums {

            @Test
            void testDefaultWriteEmitsCRCsThatADefaultReadVerifies() {
                final var location = at("t.parquet");
                ok(write(location, sample()));
                final var back = read(location);
                assertEquals(5000, back.size());
                assertEquals(4999L, values(back, "id").getLast());
            }
        }

        @Nested
        class Truncation {

            @Test
            void testAPhysicallyTruncatedFileFailsLoud() throws IOException {
                final var location = at("t.parquet");
                ok(write(location, sample()));
                final var path = Path.of(location.path());
                final var bytes = Files.readAllBytes(path);
                Files.write(path, Arrays.copyOf(bytes, (int) Math.floor(bytes.length * 0.6)));
                // The footer is gone, so the read fails whatever the options; it never returns made-up data.
                err(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()));
                err(new ParquetReader(ParquetOptions.builder().tolerate(true).verify(false).build()).read(LOCAL,
                        location, ScanOptions.defaults()));
            }

            /**
             * The file halves of the hand-written chunks in {@code ColumnTests}: a written file, overstated.
             */
            @ParameterizedTest
            @ValueSource(booleans = {false, true})
            void testShortChunkFailsLoudByDefault(final boolean nullable) {
                final var location = at("overstated.parquet");
                ok(write(location, Written.numbers(nullable)));
                Written.overstated(Path.of(location.path()), 3);
                failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()),
                        Kind.CORRUPT);
            }

            @ParameterizedTest
            @ValueSource(booleans = {false, true})
            void testShortChunkPadsWithNullNotZeroWhenTolerated(final boolean nullable) {
                final var location = at("overstated.parquet");
                ok(write(location, Written.numbers(nullable)));
                Written.overstated(Path.of(location.path()), 3);
                final var table = read(location, ParquetOptions.builder().tolerate(true).build());
                assertEquals(Arrays.asList(1L, 2L, 3L, 4L, 5L, null, null, null), values(table, "i"));
                assertEquals(Arrays.asList(1.5, 2.5, 3.5, 4.5, 5.5, null, null, null), values(table, "d"));
                // The data is authoritative: a padded column is nullable however the file declared it.
                assertTrue(table.schema().fields().stream().allMatch(Field::nullable));
            }
        }

        @Nested
        class ResourceLeaksOnFailure {

            /**
             * A list field with no child fails the schema conversion, before any file is created.
             */
            @Test
            void testAWriteWhoseSchemaConversionFailsLeavesNoTmp() {
                final var location = at("t.parquet");
                final var bad = table(List.of(boxed("l", DataType.LIST, List.of(List.of(1L)), true)),
                        Field.of("l", DataType.LIST, true));
                failsWith(write(location, bad), Kind.INVALID,
                        "Parquet cannot write column \"l\": a LIST has one element field, and it has 0");
                assertEquals(List.of(), temps());
                assertFalse(Files.exists(Path.of(location.path())));
            }

        }
    }

    @Nested
    class Streaming {

        @Test
        void testStreamingWriteAccruesBatchesIntoFullRowGroups() {
            final var location = at("s.parquet");
            // Five batches of 50 rows in row groups of 100: 250 rows in 3 row groups.
            ok(frames(location, ParquetOptions.builder().rows(100).build(),
                    IntStream.range(0, 5).mapToObj(b -> ids(b * 50, 50)).toArray(Table[]::new)));
            final var table = read(location);
            assertEquals(250, table.size());
            assertEquals(LongStream.range(0, 250).boxed().toList(), values(table, "id"));
            assertEquals("n249", values(table, "name").getLast());
            assertEquals(3, footer(location).groups().size());
        }

        @Test
        void testWriteTableStillRoundTripsMemoryFixedPath() {
            final var location = at("w.parquet");
            ok(write(location, ids(0, 250), ParquetOptions.builder().rows(100).build()));
            final var table = read(location);
            assertEquals(250, table.size());
            assertEquals(0L, values(table, "id").getFirst());
            assertEquals(249L, values(table, "id").getLast());
        }

        @Test
        void testEndToEndCSVStreamParquetStreamRead() throws IOException {
            final var csv = directory.resolve("in.csv");
            final var rows = IntStream.range(0, 300).mapToObj(i -> i + ",v" + i).toList();
            Files.writeString(csv, "id,name\n" + String.join("\n", rows));
            final var location = at("out.parquet");
            ok(DataFrame.write(LOCAL, location, DataFrame.batches(LOCAL, Location.file(csv.toString()),
                    CSVOptions.defaults(), 64, ScanOptions.defaults()), ParquetOptions.builder().rows(128).build()));
            final var table = read(location);
            assertEquals(300, table.size());
            assertEquals(LongStream.range(0, 300).boxed().toList(), values(table, "id"));
            assertEquals("v299", values(table, "name").get(299));
        }

        @Test
        void testEmptyStreamWritesAValidEmptyFile() {
            final var location = at("e.parquet");
            ok(frames(location, ParquetOptions.defaults(), ids(0, 0)));
            assertEquals(0, read(location).size());
        }

        /**
         * A stream with no batch has no schema, so nothing is written.
         */
        @Test
        void testAStreamWithNoBatchWritesNothing() {
            final var location = at("none.parquet");
            ok(stream(location, ParquetOptions.defaults()));
            assertFalse(Files.exists(Path.of(location.path())));
            assertEquals(List.of(), temps());
        }
    }

    @Nested
    class StreamingNulls {

        private Table batch(final int start, final int count) {
            final var ids = new ArrayList<Long>();
            final var names = new ArrayList<String>();
            for (var i = start; i < start + count; i++) {
                ids.add(i % 2 == 0 ? null : (long) i);
                names.add(i % 3 == 0 ? null : "n" + i);
            }
            return table(List.of(longs("id", DataType.INT64, ids, true), ok(StringColumn.of("name", names))),
                    Field.of("id", DataType.INT64, true), Field.of("name", DataType.STRING, true));
        }

        @Test
        void testStreamedNullableBatchesRoundTripAcrossRowGroupBoundaries() {
            final var location = at("n.parquet");
            // Seven batches of 30 rows in row groups of 100: boundaries at 100 and 200.
            ok(frames(location, ParquetOptions.builder().rows(100).build(),
                    IntStream.range(0, 7).mapToObj(b -> batch(b * 30, 30)).toArray(Table[]::new)));
            final var table = read(location);
            assertEquals(210, table.size());
            final var id = values(table, "id");
            final var name = values(table, "name");
            for (var i = 0; i < 210; i++) {
                assertEquals(i % 2 == 0 ? null : (long) i, id.get(i), "id[" + i + "]");
                assertEquals(i % 3 == 0 ? null : "n" + i, name.get(i), "name[" + i + "]");
            }
        }
    }

    /**
     * Each write has its own temporary file, so two writers racing to one location cannot mix their bytes.
     */
    @Nested
    class ConcurrentWrite {

        @Test
        void testConcurrentWritersToOneDestinationBothProduceValidFiles() {
            final var location = at("out.parquet");
            final var first = CompletableFuture.supplyAsync(() -> write(location, Written.table(List.of(
                    longs("v", DataType.INT64, LongStream.range(0, 500).boxed().toList(), false)),
                    Field.of("v", DataType.INT64, false))));
            final var second = CompletableFuture.supplyAsync(() -> write(location, Written.table(List.of(
                    longs("v", DataType.INT64, LongStream.range(1000, 1500).boxed().toList(), false)),
                    Field.of("v", DataType.INT64, false))));
            ok(first.join());
            ok(second.join());
            final var back = read(location);
            assertEquals(500, back.size());
            final var head = (Long) values(back, "v").getFirst();
            assertTrue(head == 0 || head == 1000);
            assertEquals(List.of(), temps());
        }
    }

    /**
     * A high-cardinality integer column is DELTA_BINARY_PACKED. A column with no null is required, so its pages carry
     * no definition levels; the encoder must agree with the schema.
     */
    @Nested
    class DeltaEncoding {

        private Table trip(final Table table) {
            final var location = at("d.parquet");
            ok(write(location, table));
            return read(location);
        }

        private Table ints(final List<Long> values, final boolean nullable) {
            return table(List.of(boxed("id", DataType.INT64, values, nullable)),
                    Field.of("id", DataType.INT64, nullable));
        }

        private Table int32s(final List<Long> values) {
            return table(List.of(longs("id", DataType.INT32, values, false)), Field.of("id", DataType.INT32, false));
        }

        /**
         * Distinct values, which defeat the dictionary.
         */
        private List<Long> distinct(final int count) {
            return LongStream.range(0, count).map(i -> i * 7919).boxed().toList();
        }

        @Test
        void testAnInt32DeltaSpanningMoreThan2To31RoundTrips() {
            final var values = List.of(-2000000000L, 2000000000L, -1999999999L, 1999999998L, -1999999997L,
                    1999999996L);
            assertEquals(values, values(trip(int32s(values)), "id"));
        }

        @Test
        void testInt32ExtremesRoundTrip() {
            final var values = List.of(-2147483648L, 2147483647L, -2147483648L, 2147483647L);
            assertEquals(values, values(trip(int32s(values)), "id"));
        }

        @Test
        void testAnOrdinaryInt32ColumnStillRoundTrips() {
            final var values = distinct(300);
            assertEquals(values, values(trip(int32s(values)), "id"));
        }

        @Test
        void testAnInt64DeltaSpanningMoreThan2To63StillRoundTrips() {
            final var values = List.of(0L, Long.MAX_VALUE, 0L);
            assertEquals(values, values(trip(ints(values, false)), "id"));
        }

        @Test
        void testNonNullableDeltaColumnRoundTrips() {
            assertEquals(distinct(300), values(trip(ints(distinct(300), false)), "id"));
        }

        @Test
        void testNullableDeltaColumnWithNoActualNullsRoundTrips() {
            assertEquals(distinct(300), values(trip(ints(distinct(300), true)), "id"));
        }

        @Test
        void testNullableDeltaColumnWithNullsPreservesNullPositions() {
            final var values = LongStream.range(0, 300).mapToObj(i -> i % 2 == 0 ? i * 7919 : null).toList();
            assertEquals(values, values(trip(ints(values, true)), "id"));
        }
    }

    @Nested
    class ExternalRead {

        @Test
        void testUint64BigIntSurvivesAReadWriteReadRoundTrip() {
            final var table = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL,
                    Chunks.fixture("parquet/uint_pyarrow.parquet"), ScanOptions.defaults()));
            final var location = at("rt.parquet");
            ok(write(location, table));
            // decimal(20,0) is written as a 9-byte FIXED_LEN_BYTE_ARRAY, without loss.
            assertEquals(new Decimal(new BigInteger("18000000000000000000"), 0), read(location).row(0).get("u64"));
        }
    }

    @Nested
    class DefinitionLevelsDecodedIntoABuffer {

        private List<Object> trip(final List<Double> values) {
            final var location = at(values.size() + "-" + values.getFirst() + ".parquet");
            // Streamed batches keep the column optional even with no nulls.
            final var schema = new Schema(List.of(Field.of("x", DataType.FLOAT64)));
            final var sink = ok(new ParquetWriter(ParquetOptions.builder().rows(3000).build()).open(LOCAL, location,
                    schema));
            ok(sink.write(ok(Table.of("t", List.of(ok(FloatColumn.of("x", DataType.FLOAT64, values, true))),
                    schema))));
            ok(sink.close());
            return values(read(location), "x");
        }

        @Test
        void testAnOptionalColumnWithAndWithoutNullsReadsBackExactly() {
            final var full = IntStream.range(0, 10000).mapToObj(i -> i * 0.5).toList();
            assertEquals(full, trip(full));
            final var holes = IntStream.range(0, 10000).mapToObj(i -> i % 7 == 0 ? null : i * 1.5).toList();
            assertEquals(holes, trip(holes));
        }
    }

    @Nested
    class StreamingWriters {

        /**
         * The Arrow case is the arrow module's.
         */
        @Nested
        class StreamingWritersRejectAWidenedBatchNoTruncation1 {

            @Test
            void testParquetInt64BatchUnderAFrozenInt32SchemaThrows() {
                final var location = at("a.parquet");
                final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, location,
                        ints("n", DataType.INT32, List.of(1L)).schema()));
                ok(sink.write(ints("n", DataType.INT32, List.of(1L))));
                failsWith(sink.write(ints("n", DataType.INT64, List.of(1L << 40))), Kind.SCHEMA,
                        "Batch schema does not match the Parquet writer schema; every batch must have the same "
                                + "columns in the same order and EXACT type (a wider batch is not narrowed: declare "
                                + "the wider type when opening the writer)");
                sink.abort();
                assertEquals(List.of(), temps());
            }

            @Test
            void testACorrectlyInt64DeclaredParquetRoundTripPreserves1Shl40() {
                final var location = at("b.parquet");
                final var table = ints("n", DataType.INT64, List.of(1L, 1L << 40));
                final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, location,
                        table.schema()));
                ok(sink.write(table));
                ok(sink.close());
                assertEquals(List.of(1L, 1L << 40), values(read(location), "n"));
            }
        }

        @Nested
        class FinalizationLeavesNoOrphan5 {

            @Test
            void testParquetWriterCloseFailureSelfCleansTheTemp() throws IOException {
                final var location = at("x.parquet");
                // Publishing onto a directory fails.
                Files.createDirectory(Path.of(location.path()));
                final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, location,
                        ints("n", DataType.INT64, List.of(1L)).schema()));
                ok(sink.write(ints("n", DataType.INT64, List.of(1L))));
                failsWith(sink.close(), Kind.IO);
                assertEquals(List.of(), temps());
                // The abandoned sink stays abandoned.
                failsWith(sink.close(), Kind.INVALID, "The Parquet sink was abandoned");
                failsWith(sink.write(ints("n", DataType.INT64, List.of(1L))), Kind.INVALID);
                sink.abort();
            }
        }
    }

    /**
     * The writer never writes a corrupt file.
     */
    @Nested
    class TheWriterNeverWritesACorruptFile {

        @Test
        void testATopLevelColumnNamedLikeANestedLeaf() {
            final var location = at("collide.parquet");
            ok(write(location, Written.collide()));
            final var rows = new ArrayList<Map<Object, Object>>();
            rows.add(Written.map("id", 1L, "s", Written.map("id", 10L)));
            rows.add(Written.map("id", 2L, "s", Written.map("id", null)));
            rows.add(Written.map("id", 3L, "s", null));
            assertEquals(ColumnTests.Fixtures.text(rows), ColumnTests.Fixtures.text(read(location).rows()));
        }

        @Test
        void testANullInARequiredColumnIsRefused() {
            final var location = at("required.parquet");
            final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, location,
                    new Schema(List.of(Field.of("a", DataType.INT64, false)))));
            // Batches are buffered, so the refusal comes from the batch or the flush at close.
            final var batch = sink.write(table(List.of(longs("a", DataType.INT64, Arrays.asList(1L, null, 3L), true)),
                    Field.of("a", DataType.INT64)));
            failsWith(batch.ok() ? sink.close() : batch, Kind.INVALID, "required");
            assertFalse(Files.exists(Path.of(location.path())));
            assertEquals(List.of(), temps());
        }

        @Test
        void testLargeValuesAreSplitIntoBoundedPages() {
            // 6 MiB of text: one page before, which a reader capped at 2 MiB a page refused.
            final var location = at("big.parquet");
            final var value = "x".repeat(2048);
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 3000; i++) {
                rows.add(Map.of("s", value + i));
            }
            ok(write(location, ok(Table.rows("t", rows))));
            final var back = read(location, ParquetOptions.builder().page(2 << 20).build());
            assertEquals(3000, back.size());
            assertEquals(value + 2999, back.column("s").value().orElseThrow().value(2999));
        }
    }

    @Nested
    class ParquetWritesAreCrashSafe {

        @Test
        void testNoTmpLeftAfterASuccessfulWrite() {
            final var location = at("data.parquet");
            ok(write(location, Written.sample()));
            assertTrue(Files.exists(Path.of(location.path())));
            assertEquals(List.of(), temps());
        }

        /**
         * The stream yields an Err of INVALID, and the write leaves no file.
         */
        @Test
        void testAStreamFailureLeavesNoFile() {
            final var location = at("streamed.parquet");
            final Stream<Result<DataFrame, ErrorDetails>> batches = Stream.of(Result.ok(DataFrame.of(
                    Written.sample())), Result.fail(Kind.INVALID, "boom mid-stream"));
            failsWith(DataFrame.write(LOCAL, location, batches, ParquetOptions.builder().rows(10).build()),
                    Kind.INVALID, "boom mid-stream");
            assertFalse(Files.exists(Path.of(location.path())));
            assertEquals(List.of(), temps());
        }
    }

    @Nested
    class StreamingParquetEdgeCases {

        @Test
        void test9ALargeSingleBatchSpanningManyRowGroupsRoundTrips() {
            final var location = at("big.parquet");
            final var table = table(List.of(longs("v", DataType.INT64, Written.range(5000), false)),
                    Field.of("v", DataType.INT64));
            final var sink = ok(new ParquetWriter(ParquetOptions.builder().rows(500).build()).open(LOCAL, location,
                    table.schema()));
            ok(sink.write(table));
            ok(sink.close());
            assertEquals(Written.range(5000), values(read(location), "v"));
            assertEquals(10, footer(location).groups().size());
        }

        @Nested
        class StreamingParquetRejectsSchemaDrift7 {

            @Test
            void testADriftedSecondBatchThrowsAndLeavesNoTemp() {
                final var location = at("drift.parquet");
                final var a = table(List.of(longs("x", DataType.INT64, List.of(1L, 2L), true)),
                        Field.of("x", DataType.INT64));
                final var b = table(List.of(longs("y", DataType.INT64, List.of(3L), true)),
                        Field.of("y", DataType.INT64));
                failsWith(stream(location, ParquetOptions.defaults(), a, b), Kind.SCHEMA);
                assertEquals(List.of(), temps());
                assertFalse(Files.exists(Path.of(location.path())));
            }
        }
    }

    // writer boundaries report failures as Err

    /**
     * 'finding 5' ({@code rowGroupSize: 0}) is in {@code ParquetOptionsTests}.
     */
    @Nested
    class ParquetEdgeCases {

        @Nested
        class NoTempOrphanOnAFailedRename {

            @Test
            void testParquetWriteToADestinationThatIsADirectoryLeavesNoTmp() throws IOException {
                final var location = at("dest.parquet");
                Files.createDirectory(Path.of(location.path()));
                failsWith(write(location, table(List.of(boxed("v", DataType.INT64, List.of(1L, 2L), true)),
                        Field.of("v", DataType.INT64))), Kind.IO);
                assertEquals(List.of(), temps());
            }
        }
    }

    /**
     * A sink's life cycle.
     */
    @Nested
    class Sinks {

        /**
         * The closed state: a write or a second close after close is INVALID and leaves the file as it was; abort
         * after close is harmless.
         */
        @Test
        void testWriteBatchAndCloseAfterCloseAreInvalid() throws IOException {
            final var location = at("s.parquet");
            final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, location,
                    Written.sample().schema()));
            ok(sink.write(Written.sample()));
            ok(sink.close());
            final var size = Files.size(Path.of(location.path()));
            failsWith(sink.write(Written.sample()), Kind.INVALID, "The Parquet sink is closed");
            failsWith(sink.close(), Kind.INVALID, "The Parquet sink is closed");
            sink.abort();
            assertEquals(size, Files.size(Path.of(location.path())));
            assertEquals(50, read(location).size());
        }

        @Test
        void testWriteBatchAndCloseAfterAbortAreInvalidAndWriteNothing() {
            final var location = at("s.parquet");
            final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, location,
                    Written.sample().schema()));
            ok(sink.write(Written.sample()));
            sink.abort();
            failsWith(sink.write(Written.sample()), Kind.INVALID, "The Parquet sink was abandoned");
            failsWith(sink.close(), Kind.INVALID, "The Parquet sink was abandoned");
            assertFalse(Files.exists(Path.of(location.path())));
            assertEquals(List.of(), temps());
        }

        @Test
        void testAnAbortedSinkPublishesNothingAndLeavesAnEarlierFile() {
            final var location = at("s.parquet");
            ok(write(location, Written.sample()));
            final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, location,
                    Written.ids(1).schema()));
            ok(sink.write(Written.ids(1)));
            sink.abort();
            sink.abort();
            assertEquals(50, read(location).size());
            assertEquals(List.of(), temps());
        }

        @Test
        void testAnEmptySinkWritesAFileWithNoRows() {
            final var location = at("s.parquet");
            final var sink = ok(new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, location,
                    Written.sample().schema()));
            ok(sink.close());
            assertEquals(0, read(location).size());
            assertEquals(List.of("id", "name"), read(location).schema().names());
        }
    }

    /**
     * The bytes written equal the reference writer's output for the same table and options. Uncompressed files
     * ({@code written/plain/}) are equal whatever the table; compressed ones are equal where the codec's output is,
     * which for Snappy holds for small numeric pages but not for text, so there the compressed pages, and the sizes
     * and offsets after them, differ, while the data before compression does not. The footers differ only in the
     * version they name (this library's, and the reference writer's), which {@code mine} writes as the reference one.
     */
    @Nested
    class ReferenceBytes {

        /**
         * Asserts {@code mine} is the reference file {@code reference} but for the sign of float and double zero
         * bounds, which this writer writes as the Parquet spec asks (a min of -0.0, a max of +0.0) and the reference
         * writer as the first zero it met: the same length, and each byte that differs the sign byte of a zero, every
         * byte before it in the zero's width zero in both.
         */
        private static void zeroed(final byte[] reference, final byte[] mine, final String label) {
            assertEquals(reference.length, mine.length, label);
            for (var i = 0; i < reference.length; i++) {
                if (reference[i] == mine[i]) {
                    continue;
                }
                final var sign = (reference[i] == 0 && mine[i] == (byte) 0x80)
                        || (reference[i] == (byte) 0x80 && mine[i] == 0);
                assertTrue(sign && (before(reference, mine, i, 3) || before(reference, mine, i, 7)), label
                        + ": byte " + i + " differs, not a zero's sign");
            }
        }

        /**
         * Whether the {@code count} bytes before {@code at} are zero in both files.
         */
        private static boolean before(final byte[] reference, final byte[] mine, final int at, final int count) {
            if (at < count) {
                return false;
            }
            for (var i = at - count; i < at; i++) {
                if (reference[i] != 0 || mine[i] != 0) {
                    return false;
                }
            }
            return true;
        }

        private byte[] reference(final String name) {
            return Written.read(Chunks.root().resolve("written").resolve(name));
        }

        /**
         * The file written here at {@code location}, naming the reference version as the reference files do.
         */
        private byte[] mine(final Location location) {
            return Written.reference(Written.read(Path.of(location.path())));
        }

        @Test
        void testEveryUncompressedFileEqualsTheReference() {
            for (final var file : Written.plains()) {
                final var location = Written.write(directory, file);
                assertArrayEquals(reference("plain/" + file.name()), mine(location), file.name());
            }
        }

        @Test
        void testAStreamedFileEqualsTheReference() {
            final var location = at("stream.parquet");
            final var sink = ok(new ParquetWriter(ParquetOptions.builder().compression(ParquetCompression.NONE)
                    .rows(100).indexes(false).build()).open(LOCAL, location, Written.STREAMED));
            for (final var base : List.of(0, 1000, 2000)) {
                ok(sink.write(Written.streamed(base)));
            }
            ok(sink.close());
            zeroed(reference("plain/stream.parquet"), mine(location), "stream.parquet");
        }

        @Test
        void testEveryUncompressedNestedFileEqualsTheReference() {
            for (final var file : Written.nesteds()) {
                final var location = Written.write(directory, file);
                zeroed(reference("plain/nested/" + file.name()), mine(location), file.name());
            }
        }

        @Test
        void testANestedStreamedFileEqualsTheReference() {
            final var location = at("stream.parquet");
            final var sink = ok(new ParquetWriter(ParquetOptions.builder().compression(ParquetCompression.NONE)
                    .rows(4).indexes(false).build()).open(LOCAL, location, Written.NESTED));
            for (final var base : List.of(0L, 100L, 200L)) {
                ok(sink.write(Written.nestedStream(base)));
            }
            ok(sink.close());
            assertArrayEquals(reference("plain/nested/stream.parquet"), mine(location));
        }

        @Test
        void testSnappyFilesOfNumbersEqualTheReference() {
            for (final var name : List.of("cap.parquet", "pages.parquet", "booleans.parquet", "malformed.parquet")) {
                final var location = Written.write(directory, name);
                assertArrayEquals(reference(name), mine(location), name);
            }
        }

        /**
         * The Snappy files that differ hold the same pages before compression: their footers agree on all else.
         */
        @Test
        void testSnappyFilesOfTextDifferOnlyInTheirCompressedPages() {
            for (final var name : List.of("flat.parquet", "sample.parquet", "plain.parquet", "store.parquet",
                    "store10.parquet", "overstated.parquet")) {
                final var location = Written.write(directory, name);
                final var mine = footer(location);
                final var theirs = footer(Chunks.fixture("written/" + name));
                assertEquals(theirs.schema(), mine.schema(), name);
                assertEquals(theirs.rows(), mine.rows(), name);
                assertEquals(theirs.groups().size(), mine.groups().size(), name);
                for (var g = 0; g < mine.groups().size(); g++) {
                    final var a = mine.groups().get(g);
                    final var b = theirs.groups().get(g);
                    assertEquals(b.bytes(), a.bytes(), name);
                    for (var c = 0; c < a.columns().size(); c++) {
                        final var x = a.columns().get(c).metadata();
                        final var y = b.columns().get(c).metadata();
                        assertEquals(List.of(y.type(), y.encodings(), y.path(), y.codec(), y.values(),
                                y.uncompressed()),
                                List.of(x.type(), x.encodings(), x.path(), x.codec(), x.values(),
                                        x.uncompressed()),
                                name);
                    }
                }
                // Tolerant, for the overstated file.
                final var tolerant = ParquetOptions.builder().tolerate(true).build();
                assertEquals(read(Chunks.fixture("written/" + name), tolerant).rows(), read(location, tolerant).rows(),
                        name);
            }
        }
    }

    /**
     * Time formats in Parquet: {@code id} and a nullable TIME {@code t}.
     */
    @Nested
    class TimeFormats {

        private static final List<Duration> VALUES = Arrays.asList(Duration.ZERO, Duration.ofHours(9).plusMinutes(15),
                null, Duration.ofHours(23).plusMinutes(59).plusSeconds(59).plusNanos(999_999_000L),
                Duration.ofHours(12).plusNanos(1000));

        private static Table times(final List<Duration> values) {
            return table(List.of(longs("id", DataType.INT64, LongStream.range(0, values.size()).boxed().toList(),
                    false), boxed("t", DataType.TIME, values, true)), Field.of("id", DataType.INT64, false),
                    Field.of("t", DataType.TIME));
        }

        @Test
        void testParquetRoundTripsTIMEAsTIMEMICROS() {
            final var location = at("t.parquet");
            ok(write(location, times(VALUES)));
            final var back = read(location);
            assertEquals(DataType.TIME, back.schema().field("t").orElseThrow().type());
            assertEquals(VALUES, values(back, "t"));
            final var element = footer(location).schema().stream().filter(e -> "t".equals(e.name())).findFirst()
                    .orElseThrow();
            final var time = (TimeType) element.logical();
            assertFalse(time.utc());
            assertEquals(TimeUnit.MICROS, time.unit());
        }

        @Test
        void testAParquetTIMEOutsideADayIsCorrupt() {
            final var location = at("bad.parquet");
            ok(write(location, times(List.of(Duration.ofDays(2)))));
            failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()),
                    Kind.CORRUPT);
        }
    }
}
