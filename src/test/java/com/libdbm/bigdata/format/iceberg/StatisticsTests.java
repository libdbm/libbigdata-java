package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Paths;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import com.libdbm.bigdata.format.iceberg.internal.Statistics;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The statistics a data file's manifest entry carries ({@link Statistics}): per-column counts and bounds, bound order
 * and infinities, each bound against the Iceberg spec's single-value encoding, NaN counts, a nested column without
 * statistics, the writer's bounds read back for pruning, and a partition summary per result type.
 */
@Timeout(60)
class StatisticsTests {

    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());

    /**
     * The data file the current snapshot's first manifest lists first.
     */
    static DataFile written(final Storage storage, final Location root) {
        final var snapshots = (List<?>) WriterTests.current(storage, root).json().get("snapshots");
        final var list = Paths.confined(storage, root, (String) ((Map<?, ?>) snapshots.getLast()).get(
                "manifest-list"), false);
        try (var manifests = Manifests.list(storage, list, AvroOptions.defaults())) {
            final var manifest = manifests.findFirst().orElseThrow();
            try (var entries = Manifests.entries(storage, Paths.confined(storage, root, manifest.path(), false),
                    AvroOptions.defaults(), manifest.sequence())) {
                return entries.findFirst().orElseThrow().file();
            }
        }
    }

    /**
     * Each top-level column's field id, by name, from the current schema.
     */
    static Map<String, Integer> ids(final Storage storage, final Location root) {
        final var ids = new HashMap<String, Integer>();
        ok(new IcebergReader(IcebergOptions.defaults()).schema(storage, root)).fields()
                .forEach(field -> ids.put(field.name(), field.id()));
        return ids;
    }

    private static byte[] little(final long value, final int width) {
        final var buffer = ByteBuffer.allocate(width).order(ByteOrder.LITTLE_ENDIAN);
        return width == 4 ? buffer.putInt((int) value).array() : buffer.putLong(value).array();
    }

    /**
     * Per-column counts and bounds, in code point order, infinities kept.
     */
    @Nested
    class PositionAndEqualityDeletes {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://test/t"));

        @Test
        void testDataFileManifestCarriesPerColumnCountsAndBounds() {
            ok(WRITER.write(storage, root, table(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("name", DataType.STRING)),
                    List.of(List.of(10L, 20L, 30L, 40L),
                            Arrays.asList("a", "b", null, "d")))));
            final var file = written(storage, root);
            final var id = ids(storage, root);
            assertEquals(4L, file.values().get(id.get("id")));
            assertEquals(4L, file.values().get(id.get("name")));
            assertEquals(0L, file.nulls().get(id.get("id")));
            assertEquals(1L, file.nulls().get(id.get("name")));
            assertEquals(10L, ByteBuffer.wrap(file.lower().get(id.get("id"))).order(ByteOrder.LITTLE_ENDIAN)
                    .getLong());
            assertEquals(40L, ByteBuffer.wrap(file.upper().get(id.get("id"))).order(ByteOrder.LITTLE_ENDIAN)
                    .getLong());
            assertEquals("a", new String(file.lower().get(id.get("name")), StandardCharsets.UTF_8));
            assertEquals("d", new String(file.upper().get(id.get("name")), StandardCharsets.UTF_8));
        }

        @Test
        void testBoundsUseCodePointOrderAndKeepInfinity() {
            ok(WRITER.write(storage, root, table(List.of(Field.of("s", DataType.STRING, false),
                    Field.of("x", DataType.FLOAT64, false)),
                    List.of(List.of("！", "😀"),
                            List.of(1.0, Double.POSITIVE_INFINITY)))));
            final var file = written(storage, root);
            final var id = ids(storage, root);
            assertEquals("😀", new String(file.upper().get(id.get("s")), StandardCharsets.UTF_8));
            assertEquals(Double.POSITIVE_INFINITY, ByteBuffer.wrap(file.upper().get(id.get("x")))
                    .order(ByteOrder.LITTLE_ENDIAN).getDouble());
            assertEquals(0L, file.nans().get(id.get("x")));
        }
    }

    /**
     * The bounds, each against the Iceberg spec's single-value binary form.
     */
    @Nested
    class Bounds {

        private static final Instant DAY = Instant.parse("2017-11-16T00:00:00Z");
        private static final Instant LATER = Instant.parse("2017-11-17T00:00:00Z");
        private static final Instant AT = Instant.parse("2017-11-16T22:31:08Z");
        private static final Instant BEFORE = Instant.parse("1969-12-31T23:59:59.999999Z");
        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://test/t"));

        @Test
        void testEachDecisionSixFormIsTheSpecsEncoding() {
            final var fields = List.of(Field.of("d", DataType.DATE), Field.of("t", DataType.TIME),
                    Field.of("ts", DataType.TIMESTAMP), Field.decimal("amt", 9, 2), Field.of("bin", DataType.BINARY),
                    Field.of("b", DataType.BOOLEAN));
            ok(WRITER.write(storage, root, table(fields, List.of(List.of(LATER, DAY),
                    List.of(Duration.ofSeconds(81068), Duration.ofMillis(1)), List.of(AT, BEFORE),
                    List.of(BigInteger.valueOf(1420), BigInteger.valueOf(-1)),
                    List.of(new byte[]{0, 1, 2, 3}, new byte[]{(byte) 0xFF}), List.of(true, false)))));
            final var file = written(storage, root);
            final var id = ids(storage, root);
            // A date is its days from 1970-01-01 as a 4-byte little-endian int: 2017-11-16 is day 17486.
            assertArrayEquals(little(17486, 4), file.lower().get(id.get("d")));
            assertArrayEquals(little(17487, 4), file.upper().get(id.get("d")));
            // A time is its microseconds from midnight, an 8-byte little-endian long: 22:31:08 is 81068000000.
            assertArrayEquals(little(1000, 8), file.lower().get(id.get("t")));
            assertArrayEquals(little(81_068_000_000L, 8), file.upper().get(id.get("t")));
            // A timestamp is its microseconds from the epoch, likewise, before 1970 negative.
            assertArrayEquals(little(-1, 8), file.lower().get(id.get("ts")));
            assertArrayEquals(little(1_510_871_468_000_000L, 8), file.upper().get(id.get("ts")));
            // A decimal is its unscaled value as minimal big-endian two's complement: 14.20 is 1420 (0x058C).
            assertArrayEquals(new byte[]{(byte) 0xFF}, file.lower().get(id.get("amt")));
            assertArrayEquals(new byte[]{0x05, (byte) 0x8C}, file.upper().get(id.get("amt")));
            // Binary is its bytes, ordered as unsigned bytes.
            assertArrayEquals(new byte[]{0, 1, 2, 3}, file.lower().get(id.get("bin")));
            assertArrayEquals(new byte[]{(byte) 0xFF}, file.upper().get(id.get("bin")));
            // A boolean is one byte, false 0 and true 1.
            assertArrayEquals(new byte[]{0}, file.lower().get(id.get("b")));
            assertArrayEquals(new byte[]{1}, file.upper().get(id.get("b")));
            // None of these is a float, so none has a NaN count.
            assertNull(file.nans());
        }

        @Test
        void testADecimalBoundIsMinimal() {
            final var amounts = Field.decimal("amt", 38, 0);
            ok(WRITER.write(storage, root, table(List.of(amounts), List.of(List.of(BigInteger.valueOf(128),
                    BigInteger.valueOf(-129))))));
            final var file = written(storage, root);
            final var id = ids(storage, root).get("amt");
            // -129 needs two bytes (0xFF7F), and 128 two (0x0080), its sign bit clear.
            assertArrayEquals(new byte[]{(byte) 0xFF, 0x7F}, file.lower().get(id));
            assertArrayEquals(new byte[]{0x00, (byte) 0x80}, file.upper().get(id));
        }

        @Test
        void testABooleanBoundPrunesTheFileThatCannotMatch() {
            ok(WRITER.write(storage, root, table(List.of(Field.of("b", DataType.BOOLEAN)),
                    List.of(List.of(true, true)))));
            final var reader = new IcebergReader(IcebergOptions.defaults());
            final var none = new ScanOptions(null, null, null, RowFilter.compare("b", FilterOp.EQ, false), null);
            final var some = new ScanOptions(null, null, null, RowFilter.compare("b", FilterOp.EQ, true), null);
            assertEquals(0, ok(reader.read(storage, root, none)).size());
            assertEquals(2, ok(reader.read(storage, root, some)).size());
        }
    }

    /**
     * The counts beside the bounds.
     */
    @Nested
    class Counts {

        private final MemoryStorage storage = new MemoryStorage();
        private final Location root = ok(Location.parse("mem://test/t"));

        @Test
        void testNaNIsCountedAndNeverABound() {
            ok(WRITER.write(storage, root, table(List.of(Field.of("x", DataType.FLOAT64),
                    Field.of("y", DataType.FLOAT32), Field.of("n", DataType.INT64)),
                    List.of(Arrays.asList(Double.NaN,
                            -2.5, null, Double.NaN), Arrays.asList(Double.NaN, Double.NaN, Double.NaN, Double.NaN),
                            Arrays.asList(1L, 2L, 3L, 4L)))));
            final var file = written(storage, root);
            final var id = ids(storage, root);
            assertEquals(4L, file.values().get(id.get("x")));
            assertEquals(1L, file.nulls().get(id.get("x")));
            assertEquals(2L, file.nans().get(id.get("x")));
            assertArrayEquals(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(-2.5).array(),
                    file.lower().get(id.get("x")));
            assertEquals(4L, file.nans().get(id.get("y")));
            assertFalse(file.lower().containsKey(id.get("y")));
            assertFalse(file.nans().containsKey(id.get("n")));
        }

        @Test
        void testANestedColumnHasNoStatistics() {
            final var info = Field.nested("info", DataType.STRUCT, List.of(Field.of("x", DataType.INT64)));
            ok(WRITER.write(storage, root, table(List.of(Field.of("id", DataType.INT64), info),
                    List.of(List.of(1L), List.of(Map.of("x", 5L))))));
            final var file = written(storage, root);
            final var id = ids(storage, root);
            assertEquals(List.of(id.get("id")), List.copyOf(file.values().keySet()));
            assertEquals(List.of(id.get("id")), List.copyOf(file.lower().keySet()));
        }

        @Test
        void testAnEmptyFileHasCountsAndNoBounds() {
            ok(WRITER.write(storage, root, Table.empty("t", new Schema(List.of(
                    Field.of("n", DataType.INT64))))));
            final var file = written(storage, root);
            assertEquals(0L, file.records());
            assertEquals(0L, file.values().values().iterator().next());
            assertNull(file.lower());
            assertNull(file.upper());
        }
    }

    /**
     * The manifest list's partition summary, for each partition result type.
     */
    @Nested
    class Summaries {

        private static void check(final Summary summary, final boolean nulls, final Boolean nans, final byte[] lower,
                final byte[] upper) {
            assertEquals(nulls, summary.nulls());
            assertEquals(nans, summary.nans());
            assertArrayEquals(lower, summary.lower());
            assertArrayEquals(upper, summary.upper());
        }

        @Test
        void testEachResultTypeIsSummarized() {
            check(Statistics.summary(DataType.INT32, Arrays.asList(3L, null, -1L)), true, null, little(-1, 4),
                    little(3, 4));
            check(Statistics.summary(DataType.INT64, List.of(7L)), false, null, little(7, 8), little(7, 8));
            check(Statistics.summary(DataType.FLOAT32, Arrays.asList(1.5, Double.NaN)), false, true,
                    ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(1.5f).array(),
                    ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(1.5f).array());
            check(Statistics.summary(DataType.FLOAT64, List.of(2.0)), false, false,
                    ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(2.0).array(),
                    ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(2.0).array());
            check(Statistics.summary(DataType.STRING, List.of("b", "a")), false, null, new byte[]{'a'},
                    new byte[]{'b'});
            check(Statistics.summary(DataType.DATE, List.of(Bounds.LATER, Bounds.DAY)), false, null,
                    little(17486, 4), little(17487, 4));
            check(Statistics.summary(DataType.TIMESTAMP, List.of(Bounds.AT)), false, null,
                    little(1_510_871_468_000_000L, 8), little(1_510_871_468_000_000L, 8));
            // A TIME partition value is the spec's long microseconds.
            check(Statistics.summary(DataType.TIME, List.of(Duration.ofSeconds(1))), false, null,
                    little(1_000_000, 8), little(1_000_000, 8));
            check(Statistics.summary(DataType.DECIMAL, List.of(BigInteger.valueOf(1420))), false, null,
                    new byte[]{0x05, (byte) 0x8C}, new byte[]{0x05, (byte) 0x8C});
            check(Statistics.summary(DataType.BINARY, List.of(new byte[]{2}, new byte[]{1, 9})), false, null,
                    new byte[]{1, 9}, new byte[]{2});
            check(Statistics.summary(DataType.BOOLEAN, List.of(true)), false, null, new byte[]{1}, new byte[]{1});
        }

        @Test
        void testAllNullValuesHaveNoBounds() {
            final var summary = Statistics.summary(DataType.INT64, Arrays.asList(null, null));
            assertTrue(summary.nulls());
            assertNull(summary.lower());
            assertNull(summary.upper());
        }
    }
}
