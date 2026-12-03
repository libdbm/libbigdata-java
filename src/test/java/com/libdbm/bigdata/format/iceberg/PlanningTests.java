package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongPredicate;

import static com.libdbm.bigdata.format.iceberg.Handmade.field;
import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Iceberg planning cost: planning 66 files makes at most 3 stats, position deletes are indexed only for the files read,
 * and an engine reads metadata and manifests once. Also: the stats of a read and of a table whose paths are not under
 * its recorded location, and the delete index over hand-built tables, each filtered read compared with the whole read:
 * a delete by {@code referenced_data_file}, by {@code file_path} bounds alone, by bounds spanning several files, and
 * without either.
 */
@Timeout(60)
class PlanningTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    /**
     * The STAT calls a storage counts while {@link #counting}.
     */
    private final AtomicLong stats = new AtomicLong();

    private final AtomicBoolean counting = new AtomicBoolean();

    private final Fault fault = (operation, location) -> {
        if (counting.get() && operation == Fault.Operation.STAT) {
            stats.incrementAndGet();
        }
        return Optional.empty();
    };

    /**
     * The rows {@code i} of {@code 0 <= i < count}, {@code p} being {@code p<i % partitions>}.
     */
    private static Table rows(final int count, final int partitions) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            rows.add(Map.of("id", (long) i, "p", "p" + i % partitions));
        }
        return ok(Table.rows("t", rows));
    }

    /**
     * The rows, the metadata files parsed and the manifests read of {@code sql} on {@code engine}.
     */
    private static List<Long> count(final SQLEngine engine, final String sql) {
        final var counters = Counters.current();
        final var metadata = counters.metadata.get();
        final var manifests = counters.manifests.get();
        final var result = ok(engine.execute(sql));
        return List.of((long) result.size(), counters.metadata.get() - metadata,
                counters.manifests.get() - manifests);
    }

    @Test
    void testPlanning66FilesMakesAtMost3Stats() {
        final var storage = new MemoryStorage(fault);
        final var root = ok(Location.parse("mem://b/t"));
        ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).build()).write(storage, root,
                rows(66, 66)));
        counting.set(true);
        final var metadata = ok(new IcebergReader(DEFAULTS).metadata(storage, root));
        final var scan = Planner.plan(storage, root, metadata, DEFAULTS, null);
        counting.set(false);
        assertEquals(66, scan.data().size());
        assertTrue(stats.get() <= 3, stats.get() + " stats");
    }

    @Test
    void testPositionDeletesAreIndexedOnlyForTheFilesRead(@TempDir final Path directory) {
        final var path = directory.resolve("t");
        final var root = Location.file(path.toString());
        final var local = new LocalStorage();
        ok(new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).build()).write(local, root,
                rows(16, 4)));
        Tables.properties(path, Map.of("write.delete.mode", "merge-on-read"));
        // One deleted row in each of the four partitions: four delete files.
        ok(new IcebergMutations(local, root, DEFAULTS).delete(table -> {
            final var values = new ArrayList<Boolean>();
            for (final var value : table.column("id").value().orElseThrow().values()) {
                values.add((Long) value < 4);
            }
            return BoolColumn.of("m", values);
        }, null));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var footers = Counters.current().footers.get();
            final var result = ok(engine.execute("SELECT id FROM '" + path + "' WHERE p = 'p1' ORDER BY id"));
            assertEquals(List.of(5L, 9L, 13L), result.column("id").value().orElseThrow().values());
            // The partition's data file and its own delete file.
            assertEquals(2, Counters.current().footers.get() - footers);
        }
    }

    @Test
    void testAnEngineReadsMetadataAndManifestsOnce(@TempDir final Path directory) {
        final var path = directory.resolve("t");
        final var root = Location.file(path.toString());
        final var local = new LocalStorage();
        final var writer = new IcebergWriter(DEFAULTS);
        ok(writer.write(local, root, rows(4, 4)));
        ok(writer.write(local, root, rows(4, 4)));
        final var sql = "SELECT id FROM '" + path + "'";
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var first = count(engine, sql);
            assertTrue(first.get(1) > 0, first.toString());
            assertEquals(2, first.get(2));
            // Again: everything comes from the engine.
            assertEquals(List.of(8L, 0L, 0L), count(engine, sql));
            // A new commit is a new metadata file and one new manifest.
            ok(writer.write(local, root, rows(4, 4)));
            final var third = count(engine, sql);
            assertEquals(12, third.getFirst());
            assertTrue(third.get(1) > 0, third.toString());
            assertEquals(1, third.get(2));
            // Another engine starts empty.
            try (var other = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                assertEquals(3, count(other, sql).get(2));
            }
        }
    }

    @Test
    void testAReadMakesNoStatForAPathUnderTheRecordedLocation() {
        final var storage = new MemoryStorage(fault);
        final var root = ok(Location.parse("mem://b/t"));
        final var writer = new IcebergWriter(IcebergOptions.builder().partitions(List.of("p")).build());
        ok(writer.write(storage, root, rows(16, 4)));
        ok(new IcebergWriter(IcebergOptions.builder().mode(IcebergWriteMode.APPEND).build()).write(storage, root,
                rows(4, 4)));
        counting.set(true);
        final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()));
        counting.set(false);
        assertEquals(20, table.size());
        assertEquals(0, stats.get());
    }

    // --- hand-built tables --------------------------------------------------------------------------------------

    /**
     * Hand-built tables of id (long, 1) and p (long, 3), spec 0 identity on p, spec 1 unpartitioned.
     */
    @Nested
    class Handbuilt {

        private static final String FIELDS = "{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"},"
                + "{\"id\":3,\"name\":\"p\",\"required\":false,\"type\":\"long\"}";

        private static final String SPECS = "[{\"spec-id\":0,\"fields\":[{\"name\":\"p\",\"transform\":"
                + "\"identity\",\"source-id\":3,\"field-id\":1000}]},{\"spec-id\":1,\"fields\":[]}]";

        private static final List<Specs.Partition> PARTITIONED = List.of(new Specs.Partition("p", 3, 1000,
                new Transform.Identity(), DataType.INT64, null, null));

        private static final int PATH = 2147483546;
        private static final int POS = 2147483545;

        private MemoryStorage storage;
        private Location root;
        private Handmade made;
        private int count;

        private static byte[] long8(final long value) {
            return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
        }

        private static byte[] text(final String value) {
            return value.getBytes(StandardCharsets.UTF_8);
        }

        @BeforeEach
        void setup() {
            storage = new MemoryStorage(fault);
            root = ok(Location.parse("mem://test/t"));
            made = new Handmade(storage, root);
        }

        /**
         * A data file of {@code ids} in partition {@code part}, its id bounds recorded.
         */
        private DataFile data(final List<Long> ids, final long part) {
            final var parts = ids.stream().map(id -> part).toList();
            final var location = made.data("d" + count++ + ".parquet", table(List.of(field("id", DataType.INT64,
                    1), field("p", DataType.INT64, 3)), List.of(ids, parts)));
            final var low = ids.stream().mapToLong(Long::longValue).min().orElseThrow();
            final var high = ids.stream().mapToLong(Long::longValue).max().orElseThrow();
            return new DataFile(Plan.DATA, location.toString(), "PARQUET", Map.of("p", part), ids.size(), 100, null,
                    null, null, null, Map.of(1, long8(low)), Map.of(1, long8(high)), null, null, null, null, null,
                    null, null, null);
        }

        /**
         * A position delete file of the rows {@code targets} and {@code positions} give pairwise, in partition
         * {@code part} (unpartitioned when null), naming {@code referenced} and its {@code file_path} bounds given.
         */
        private DataFile deletes(final List<DataFile> targets, final List<Long> positions, final Long part,
                final String referenced, final String lower, final String upper) {
            final var location = made.data("p" + count++ + ".parquet", table(List.of(field("file_path",
                    DataType.STRING, PATH), field("pos", DataType.INT64, POS)), List.of(
                            targets.stream()
                                    .map(DataFile::path).toList(),
                            positions)));
            final var partition = new LinkedHashMap<String, Object>();
            if (part != null) {
                partition.put("p", part);
            }
            return new DataFile(Plan.POSITION, location.toString(), "PARQUET", partition, positions.size(), 100,
                    null, null, null, null, lower == null ? null : Map.of(PATH, text(lower)), upper == null ? null
                            : Map.of(PATH, text(upper)),
                    null, null, null, null, referenced, null, null, null);
        }

        private Manifest manifest(final boolean partitioned, final int content, final List<DataFile> files) {
            final var entries = files.stream().map(file -> new Entry(Plan.ADDED, 1L, 1L, 1L, file)).toList();
            final var location = made.manifest("m" + count++ + ".avro", partitioned ? PARTITIONED : List.of(),
                    true, entries);
            return Handmade.listed(location, content, partitioned ? 0 : 1, null);
        }

        private void commit(final String location, final Manifest... manifests) {
            final var list = made.list("snap-1.avro", List.of(manifests));
            made.metadata("{\"format-version\":2,\"table-uuid\":\"00000000-0000-0000-0000-000000000000\","
                    + "\"location\":\"" + location + "\",\"last-sequence-number\":1,\"last-updated-ms\":1000,"
                    + "\"last-column-id\":3,\"current-schema-id\":0,\"schemas\":[{\"type\":\"struct\","
                    + "\"schema-id\":0,\"fields\":[" + FIELDS + "]}],\"default-spec-id\":0,\"partition-specs\":"
                    + SPECS + ",\"last-partition-id\":1000,\"properties\":{},\"current-snapshot-id\":1,"
                    + "\"snapshots\":[{\"snapshot-id\":1,\"sequence-number\":1,\"timestamp-ms\":1000,"
                    + "\"manifest-list\":\"" + list + "\",\"schema-id\":0,\"summary\":{\"operation\":"
                    + "\"overwrite\"}}]}");
        }

        /**
         * The ids a read with {@code scan} gives that {@code test} keeps, sorted.
         */
        private List<Long> ids(final ScanOptions scan, final LongPredicate test) {
            final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, scan));
            return table.column("id").value().orElseThrow().values().stream().map(Long.class::cast)
                    .filter(test::test).sorted().toList();
        }

        /**
         * The ids a read filtered by {@code id = value} gives, checked against the unindexed answer: the whole
         * table's rows of that id. Returns the footers the filtered read parsed.
         */
        private long check(final long value, final List<Long> expected) {
            final var whole = ids(ScanOptions.defaults(), id -> id == value);
            final var footers = Counters.current().footers.get();
            counting.set(true);
            final var filtered = ids(ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.EQ, value))
                    .build(), id -> id == value);
            counting.set(false);
            assertEquals(whole, filtered, "the unindexed answer");
            assertEquals(expected, filtered);
            assertEquals(0, stats.get(), "no stat");
            return Counters.current().footers.get() - footers;
        }

        /**
         * a: ids 1, 2 (partition 0); b: 3, 4 and c: 5, 6 (partition 1).
         */
        private List<DataFile> files() {
            return List.of(data(List.of(1L, 2L), 0), data(List.of(3L, 4L), 1), data(List.of(5L, 6L), 1));
        }

        @Test
        void testADeleteByItsReferencedDataFileIsIndexedOnlyForThatFile() {
            final var files = files();
            final var b = files.get(1);
            final var c = files.get(2);
            commit(root.toString(), manifest(true, Plan.DATA, files), manifest(true, Plan.POSITION, List.of(
                    deletes(List.of(b), List.of(0L), 1L, b.path(), null, null),
                    deletes(List.of(c), List.of(0L), 1L, c.path(), null, null))));
            // b and its own delete file.
            assertEquals(2, check(3, List.of()));
            assertEquals(2, check(5, List.of()));
            assertEquals(1, check(1, List.of(1L)));
        }

        @Test
        void testADeleteByItsBoundsAloneIsIndexedOnlyForTheFilesTheyHold() {
            final var files = files();
            final var b = files.get(1);
            final var c = files.get(2);
            commit(root.toString(), manifest(true, Plan.DATA, files), manifest(true, Plan.POSITION, List.of(
                    deletes(List.of(b), List.of(0L), 1L, null, b.path(), b.path()),
                    deletes(List.of(c), List.of(1L), 1L, null, c.path(), c.path()))));
            assertEquals(2, check(3, List.of()));
            assertEquals(2, check(6, List.of()));
            assertEquals(2, check(4, List.of(4L)));
        }

        @Test
        void testADeleteWhoseBoundsSpanSeveralFilesAppliesToEach() {
            final var files = files();
            final var a = files.getFirst();
            final var b = files.get(1);
            final var c = files.get(2);
            // Unpartitioned, naming a and c: its bounds hold b too, which it does not name.
            final var span = deletes(List.of(a, c), List.of(0L, 1L), null, null, a.path(), c.path());
            final var within = deletes(List.of(b, c), List.of(1L, 0L), 1L, null, b.path(), c.path());
            commit(root.toString(), manifest(true, Plan.DATA, files), manifest(false, Plan.POSITION, List.of(span)),
                    manifest(true, Plan.POSITION, List.of(within)));
            assertEquals(2, check(1, List.of()));
            assertEquals(3, check(6, List.of()));
            assertEquals(3, check(5, List.of()));
            assertEquals(3, check(4, List.of()));
            assertEquals(3, check(3, List.of(3L)));
        }

        @Test
        void testADeleteWithNeitherAReferenceNorBoundsIsKept() {
            final var files = files();
            final var b = files.get(1);
            commit(root.toString(), manifest(true, Plan.DATA, files), manifest(true, Plan.POSITION, List.of(
                    deletes(List.of(b), List.of(1L), 1L, null, null, null))));
            assertEquals(2, check(4, List.of()));
            assertEquals(2, check(5, List.of(5L)));
            assertEquals(1, check(2, List.of(2L)));
        }

        @Test
        void testAPathNotUnderTheRecordedLocationIsResolvedAsBefore() {
            final var files = files();
            commit("mem://test/elsewhere", manifest(true, Plan.DATA, files));
            counting.set(true);
            final var whole = ids(ScanOptions.defaults(), id -> true);
            counting.set(false);
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), whole);
            // The list, the manifest and each data file, re-rooted at its metadata or data directory by a stat.
            assertTrue(stats.get() >= 5, stats.get() + " stats");
        }
    }
}
