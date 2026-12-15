package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.internal.Bounds;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimeType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.Statistics;
import com.libdbm.bigdata.format.parquet.internal.thrift.TimeUnit;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Parquet logical types: FLOAT16 reads as FLOAT, as DuckDB reads it; a codec this library
 * does not decode is UNSUPPORTED; nanosecond times and timestamps are truncated toward zero; and a
 * FIXED_LEN_BYTE_ARRAY(16) of the UUID logical type reads as a UUID on every path, its statistics judged as UUIDs. {@code parquet/uuid_pyarrow.parquet} is pyarrow 24's: an int32 {@code id} 1 to 5 and a {@code uuid}
 * {@code u} in row groups of two rows, with min and max statistics.
 */
class LogicalTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final String DATA = "parquet-testing/data/";

    private static final String SPEC = "f79c3e09-677c-4bbd-a479-3f349cb785e7";

    @TempDir
    Path directory;

    private static Table read(final Location location) {
        return ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location, ScanOptions.defaults()));
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    /**
     * The values of column {@code name} read in batches of {@code size} under {@code scan}.
     */
    private static List<Object> batched(final Location location, final String name, final int size,
            final ScanOptions scan) {
        final var out = new ArrayList<Object>();
        try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL, location, size, scan)) {
            batches.forEach(batch -> out.addAll(values(ok(batch), name)));
        }
        return out;
    }

    /**
     * {@code value} with its sign, so -0.0 and 0.0 differ, and NaN equals NaN.
     */
    private static String signed(final Object value) {
        if (value instanceof Number number) {
            final var real = number.doubleValue();
            if (Double.isNaN(real)) {
                return "NaN";
            }
            return (Double.doubleToRawLongBits(real) < 0 ? "-" : "+") + Math.abs(real);
        }
        return String.valueOf(value);
    }

    @Test
    void testACodecThisLibraryDoesNotDecodeIsUnsupported() {
        failsWith(new ParquetReader(ParquetOptions.defaults()).read(LOCAL,
                Chunks.fixture(DATA + "large_string_map.brotli.parquet"), ScanOptions.defaults()),
                Kind.UNSUPPORTED, "brotli");
    }

    @Nested
    class Float16 {

        private void reads(final String name, final List<String> expected) {
            final var location = Chunks.fixture(DATA + name + ".parquet");
            final var table = read(location);
            assertEquals(DataType.FLOAT32, table.schema().field("x").orElseThrow().type());
            assertEquals(expected, values(table, "x").stream().map(LogicalTests::signed).toList());
            assertEquals(expected, batched(location, "x", 3, ScanOptions.defaults()).stream()
                    .map(LogicalTests::signed).toList());
        }

        @Test
        void testFloat16NonzerosAndNansReadsAsDuckDBReadsIt() {
            reads("float16_nonzeros_and_nans", List.of("null", "+1.0", "-2.0", "NaN", "+0.0", "-1.0", "-0.0",
                    "+2.0"));
        }

        @Test
        void testFloat16ZerosAndNansReadsAsDuckDBReadsIt() {
            reads("float16_zeros_and_nans", List.of("null", "+0.0", "NaN"));
        }
    }

    @Nested
    class Nanoseconds {

        /**
         * pyarrow: 1999, -1999 and 1510871468123456789 ns, and NULL; the fixture is the Iceberg tests'.
         */
        @Test
        void testATimestampIsTruncatedTowardZero() {
            final var location = Location.file(Path.of(Chunks.root().toString(), "..", "iceberg", "v3",
                    "nanos.parquet").normalize().toString());
            final var table = read(location);
            final var expected = Arrays.asList(Conversions.timestamp(1), Conversions.timestamp(-1),
                    Conversions.timestamp(1_510_871_468_123_456L), null);
            assertEquals(expected, values(table, "at"));
            assertEquals(expected, values(table, "local"));
        }

        /**
         * pyarrow: 1999 ns, an hour and 1 ns, and NULL.
         */
        @Test
        void testATimeIsTruncatedTowardZero() {
            assertEquals(Arrays.asList(Conversions.time(1), Conversions.time(3_600_000_000L), null),
                    values(read(Chunks.fixture("parquet/time_ns.parquet")), "t"));
        }
    }

    /**
     * A UUID column reads as UUIDs on every path.
     */
    @Nested
    class UUIDs {

        private final Location fixture = Chunks.fixture("parquet/uuid_pyarrow.parquet");

        private final List<Object> uuids = Arrays.asList(UUID.fromString("00000000-0000-0000-0000-000000000001"),
                UUID.fromString("0fffffff-ffff-ffff-ffff-ffffffffffff"), UUID.fromString(SPEC),
                UUID.fromString("ffffffff-ffff-ffff-ffff-fffffffffffe"), null);

        @Test
        void testAUUIDColumnReadsAsUUIDsInTheSchemaAReadAndBatches() {
            final var schema = ok(new ParquetReader(ParquetOptions.defaults()).schema(LOCAL, fixture,
                    ScanOptions.defaults()));
            assertEquals(DataType.UUID, schema.field("u").orElseThrow().type());
            final var table = read(fixture);
            assertEquals(DataType.UUID, table.schema().field("u").orElseThrow().type());
            assertEquals(uuids, values(table, "u"));
            assertEquals(uuids, batched(fixture, "u", 3, ScanOptions.defaults()));
        }

        /**
         * UUID text written into a field marked {@link ParquetWriter#UUID}, flat and in a list, reads back as the UUID,
         * whole and in batches.
         */
        @Test
        void testWrittenUUIDTextReadsBackAsAUUID() {
            final var location = Location.file(directory.resolve("u.parquet").toString());
            final var marked = Map.<String, Object>of(ParquetWriter.UUID, true);
            final var u = Field.of("u", DataType.STRING).withMetadata(marked);
            final var list = Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.STRING)
                    .withMetadata(marked)));
            final var table = ok(Table.of("t", List.of(ok(StringColumn.of("u", Arrays.asList(SPEC.toUpperCase(),
                    null), true)), ok(ListColumn.of("l", DataType.LIST, List.of(List.of(SPEC), List.of()), true))),
                    ok(Schema.of(List.of(u, list)))));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location, table));
            final var back = read(location);
            final var spec = UUID.fromString(SPEC);
            assertEquals(Arrays.asList(spec, null), values(back, "u"));
            assertEquals(List.of(List.of(spec), List.of()), values(back, "l"));
            assertEquals(Arrays.asList(spec, null), batched(location, "u", 1, ScanOptions.defaults()));
            assertEquals(List.of(List.of(spec), List.of()), batched(location, "l", 1, ScanOptions.defaults()));
        }

        /**
         * The row groups whose 16-byte bounds, read as UUIDs, can hold the value, given as text, are kept.
         */
        @Test
        void testAFilterOnAUUIDColumnJudgesItsStatisticsAsUUIDs() {
            assertEquals(List.of(3L, 4L), batched(fixture, "id", 100, ScanOptions.builder()
                    .filter(RowFilter.compare("u", FilterOp.EQ, SPEC)).build()));
            assertEquals(List.of(1L, 2L), batched(fixture, "id", 100, ScanOptions.builder()
                    .filter(RowFilter.compare("u", FilterOp.EQ, "0fffffff-ffff-ffff-ffff-ffffffffffff")).build()));
        }

        @Test
        void testAUUIDStatisticIsItsUUIDAndAnyOtherLengthIsNoBound() {
            final var hex = HexFormat.of();
            final var bounds = Bounds.of(new Statistics(null, null, 0L, null,
                    hex.parseHex("ffffffffffffffffffffffffffffffff"), hex.parseHex("f79c3e09677c4bbda4793f349cb785e7")),
                    DataType.UUID, 2, null);
            assertEquals(UUID.fromString(SPEC), bounds.min());
            assertEquals(UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff"), bounds.max());
            final var other = Bounds.of(new Statistics(null, null, 0L, null, hex.parseHex("ff"), hex.parseHex("00")),
                    DataType.UUID, 2, null);
            assertNull(other.min());
            assertNull(other.max());
        }
    }

    /**
     * TIME(MILLIS) annotates INT32 only: on INT64, by its converted or its logical type, the column is CORRUPT before
     * a value is read. TIME(MICROS) on INT64 and TIME(MILLIS) on INT32 read.
     */
    @Test
    void testTIMEMILLISOnlyAnnotatesINT32() {
        final var converted = SchemaElement.builder().name("t").type(ParquetType.INT64).repetition(
                Repetition.REQUIRED).converted(ConvertedType.TIME_MILLIS).build();
        failsWith(Chunks.read(converted, Chunks.int64s(1000), 1, 1, ParquetOptions.defaults()), Kind.CORRUPT,
                "Parquet column \"t\": a TIME(MILLIS) annotation on INT64");
        final var logical = SchemaElement.builder().name("t").type(ParquetType.INT64).repetition(Repetition.REQUIRED)
                .logical(new TimeType(false, TimeUnit.MILLIS)).build();
        failsWith(Chunks.read(logical, Chunks.int64s(1000), 1, 1, ParquetOptions.defaults()), Kind.CORRUPT,
                "Parquet column \"t\": a TIME(MILLIS) annotation on INT64");
        final var micros = SchemaElement.builder().name("t").type(ParquetType.INT64).repetition(Repetition.REQUIRED)
                .logical(new TimeType(false, TimeUnit.MICROS)).build();
        assertEquals(1, ok(Chunks.read(micros, Chunks.int64s(1000), 1, 1, ParquetOptions.defaults())).size());
        final var millis = SchemaElement.builder().name("t").type(ParquetType.INT32).repetition(Repetition.REQUIRED)
                .converted(ConvertedType.TIME_MILLIS).build();
        assertEquals(1, ok(Chunks.read(millis, Chunks.int32s(1000), 1, 1, ParquetOptions.defaults())).size());
    }
}
