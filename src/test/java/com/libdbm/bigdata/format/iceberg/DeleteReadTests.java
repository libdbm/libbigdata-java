package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.format.iceberg.internal.Deletes;
import com.libdbm.bigdata.format.iceberg.internal.Files;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.libdbm.bigdata.format.iceberg.Handmade.field;
import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Position and equality deletes applied on read ({@link Deletes}, through {@link IcebergReader} and {@link Files}):
 * what Spark wrote to a table with position and equality deletes, and an equality delete on top; over hand-built
 * tables: running positions, sequence scoping both ways, partition and spec scoping, NULL keys, merged key sets,
 * field-id matching, projection, each CORRUPT form, the budget and the entries cap.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class DeleteReadTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();

    /**
     * id (long, 1), name (string, 2) and p (long, 3).
     */
    private static final String FIELDS = "{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"},"
            + "{\"id\":2,\"name\":\"name\",\"required\":false,\"type\":\"string\"},"
            + "{\"id\":3,\"name\":\"p\",\"required\":false,\"type\":\"long\"}";

    /**
     * Spec 0 is identity on p; spec 1 is unpartitioned.
     */
    private static final String SPECS = "[{\"spec-id\":0,\"fields\":[{\"name\":\"p\",\"transform\":\"identity\","
            + "\"source-id\":3,\"field-id\":1000}]},{\"spec-id\":1,\"fields\":[]}]";

    private static final List<Specs.Partition> PARTITIONED = List.of(new Specs.Partition("p", 3, 1000,
            new Transform.Identity(), DataType.INT64, null, null));

    private static final int PATH = 2147483546;
    private static final int POS = 2147483545;

    private MemoryStorage storage;
    private Location root;
    private Handmade made;
    private int count;

    private static List<Field> fields() {
        return List.of(field("id", DataType.INT64, 1), field("name", DataType.STRING, 2),
                field("p", DataType.INT64, 3));
    }

    // --- building tables ------------------------------------------------------------------------------------

    private static DataFile file(final int content, final Location location, final long rows, final Long part,
            final List<Integer> equality) {
        final var partition = new LinkedHashMap<String, Object>();
        if (part != null) {
            partition.put("p", part);
        }
        return Handmade.file(content, location, rows, partition, "PARQUET", equality);
    }

    private static Entry at(final long sequence, final DataFile file) {
        return new Entry(Plan.ADDED, 1L, sequence, sequence, file);
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        root = ok(Location.parse("mem://test/t"));
        made = new Handmade(storage, root);
    }

    /**
     * A data file of {@code ids}, each named n{@code id}, of partition {@code part} (or unpartitioned when null).
     */
    private DataFile data(final List<Long> ids, final Long part) {
        return data(ids, part, ParquetOptions.defaults());
    }

    private DataFile data(final List<Long> ids, final Long part, final ParquetOptions options) {
        final var names = new ArrayList<String>();
        final var parts = new ArrayList<Long>();
        for (final var id : ids) {
            names.add(id == null ? null : "n" + id);
            parts.add(part);
        }
        final var location = made.data("d" + count++ + ".parquet", table(fields(), List.of(ids, names, parts)),
                options);
        return file(Plan.DATA, location, ids.size(), part, null);
    }

    /**
     * A position delete file removing {@code positions} of {@code target}.
     */
    private DataFile positions(final DataFile target, final Long part, final long... positions) {
        final var paths = new ArrayList<String>();
        final var offsets = new ArrayList<Long>();
        for (final var position : positions) {
            paths.add(target.path());
            offsets.add(position);
        }
        final var location = made.data("p" + count++ + ".parquet", table(List.of(field("file_path",
                DataType.STRING, PATH), field("pos", DataType.INT64, POS)), List.of(paths, offsets)));
        return file(Plan.POSITION, location, positions.length, part, null);
    }

    /**
     * An equality delete file over {@code fields}, its rows {@code values} (one list per field), keyed by ids.
     */
    private DataFile equalities(final List<Field> fields, final List<List<?>> values, final Long part,
            final List<Integer> ids) {
        final var location = made.data("e" + count++ + ".parquet", table(fields, values));
        return file(Plan.EQUALITY, location, values.getFirst().size(), part, ids);
    }

    /**
     * An equality delete of the ids {@code values}, of partition {@code part} (or unpartitioned when null).
     */
    private DataFile equalities(final List<Long> values, final Long part) {
        return equalities(List.of(field("id", DataType.INT64, 1)), List.of(values), part, List.of(1));
    }

    /**
     * A manifest of {@code entries}, all of one content and one spec (0 when partitioned, else 1).
     */
    private Manifest manifest(final boolean partitioned, final int content, final List<Entry> entries) {
        final var location = made.manifest("m" + count++ + ".avro", partitioned ? PARTITIONED : List.of(),
                entries);
        return Handmade.listed(location, content == Plan.DATA ? Plan.DATA : 1, partitioned ? 0 : 1, null);
    }

    /**
     * The metadata of one snapshot listing {@code manifests}.
     */
    private void commit(final Manifest... manifests) {
        final var list = made.list("snap-1.avro", Arrays.asList(manifests));
        made.metadata("{\"format-version\":2,\"table-uuid\":\"00000000-0000-0000-0000-000000000000\","
                + "\"location\":\"" + root + "\",\"last-sequence-number\":9,\"last-updated-ms\":1000,"
                + "\"last-column-id\":3,\"current-schema-id\":0,\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,"
                + "\"fields\":[" + FIELDS + "]}],\"default-spec-id\":0,\"partition-specs\":" + SPECS
                + ",\"last-partition-id\":1000,\"properties\":{},\"current-snapshot-id\":1,\"snapshots\":[{"
                + "\"snapshot-id\":1,\"sequence-number\":9,\"timestamp-ms\":1000,\"manifest-list\":\"" + list
                + "\",\"schema-id\":0,\"summary\":{\"operation\":\"overwrite\"}}]}");
    }

    /**
     * Unpartitioned data files at the sequence numbers given and unpartitioned deletes, in one snapshot.
     */
    private void commit(final List<Entry> data, final List<Entry> deletes) {
        if (deletes.isEmpty()) {
            commit(manifest(false, Plan.DATA, data));
        } else {
            commit(manifest(false, Plan.DATA, data), manifest(false, Plan.POSITION, deletes));
        }
    }

    private List<Object> ids(final IcebergOptions options, final ScanOptions scan) {
        final var table = ok(new IcebergReader(options).read(storage, root, scan));
        return table.rows().stream().map(row -> row.get("id")).toList();
    }

    private List<Object> ids() {
        return ids(DEFAULTS, ScanOptions.defaults());
    }

    // --- a Spark table with position and equality deletes ---------------------------------------------------------

    @Nested
    class Spark {

        private Path copy;

        @BeforeEach
        void setup(@TempDir final Path directory) throws URISyntaxException {
            copy = directory.resolve("spark");
            final var base = Path.of(Objects.requireNonNull(DeleteReadTests.class.getResource("README.md")).toURI())
                    .getParent();
            Tables.clone(base.resolve("spark_deletes"), copy);
        }

        /**
         * Each row as "id name p", sorted, no row repeated.
         */
        private List<String> spark() {
            final var read = ok(new IcebergReader(DEFAULTS).read(new LocalStorage(), Location.file(copy.toString()),
                    ScanOptions.defaults()));
            final var out = new ArrayList<String>();
            for (final var row : read.rows()) {
                out.add(row.get("id") + " " + row.get("name") + " " + row.get("p"));
            }
            out.sort(null);
            assertEquals(out.size(), new HashSet<>(out).size(), "a row is repeated");
            return out;
        }

        @Test
        void testReadsWhatSparkWroteAndAnEqualityDeleteOnTop() {
            final var ids = new ArrayList<Long>();
            for (final var row : spark()) {
                ids.add(Long.parseLong(row.split(" ")[0]));
            }
            ids.sort(null);
            assertEquals(List.of(0L, 2L, 3L, 4L, 5L, 6L, 8L, 9L, 10L, 11L), ids);
            Tables.equality(copy, "id", List.of(4L));
            final var after = spark();
            assertFalse(after.contains("4 n4 1"));
            assertEquals(9, after.size());
        }
    }

    // --- position deletes ---------------------------------------------------------------------------------------

    @Nested
    class Positions {

        @Test
        void testAPositionDeleteRemovesRowsByRunningPositionAcrossRowGroups() {
            final var data = data(List.of(1L, 2L, 3L, 4L), null, ParquetOptions.builder().rows(2).build());
            commit(List.of(at(1, data)), List.of(at(1, positions(data, null, 1, 2))));
            assertEquals(List.of(1L, 4L), ids());
        }

        @Test
        void testTheLiveBatchesCarryTheFilePositionsOfTheirKeptRows() {
            final var data = data(List.of(1L, 2L, 3L, 4L), null);
            commit(List.of(at(1, data)), List.of(at(1, positions(data, null, 0, 2))));
            final var metadata = ok(new IcebergReader(DEFAULTS).metadata(storage, root));
            final var plan = Planner.plan(storage, root, metadata, DEFAULTS, null);
            final var deletes = Deletes.index(storage, plan, DEFAULTS);
            try (var live = Files.live(storage, plan, deletes, plan.data().getFirst(), null, null, DEFAULTS.parquet(),
                    2)) {
                final var batches = live.toList();
                assertEquals(2, batches.size());
                assertArrayEquals(new long[]{1}, batches.getFirst().positions());
                assertArrayEquals(new long[]{3}, batches.get(1).positions());
            }
        }

        @Test
        void testABatchEveryRowOfWhichIsDeletedIsPassedOver() {
            final var data = data(List.of(1L, 2L, 3L), null);
            commit(List.of(at(1, data)), List.of(at(1, positions(data, null, 0, 1))));
            final var batches = new IcebergReader(DEFAULTS).batches(storage, root, 2, ScanOptions.defaults())
                    .map(batch -> ok(batch).size()).toList();
            assertEquals(List.of(1), batches);
        }

        @Test
        void testAPositionDeleteAppliesWhenItsSequenceIsAtLeastTheDataFiles() {
            final var data = data(List.of(1L, 2L), null);
            commit(List.of(at(3, data)), List.of(at(3, positions(data, null, 0))));
            assertEquals(List.of(2L), ids());
        }

        @Test
        void testAPositionDeleteOfAnOlderSequenceLeavesANewerDataFile() {
            final var data = data(List.of(1L, 2L), null);
            commit(List.of(at(3, data)), List.of(at(2, positions(data, null, 0))));
            assertEquals(List.of(1L, 2L), ids());
        }

        @Test
        void testAPositionDeleteNamingAnotherFileLeavesThisOne() {
            final var data = data(List.of(1L, 2L), null);
            final var other = data(List.of(3L, 4L), null);
            commit(List.of(at(1, data), at(1, other)), List.of(at(1, positions(other, null, 1))));
            assertEquals(List.of(1L, 2L, 3L), ids());
        }

        @Test
        void testPositionDeletesOfSeveralFilesAllApply() {
            final var data = data(List.of(1L, 2L, 3L), null);
            commit(List.of(at(1, data)), List.of(at(1, positions(data, null, 0)), at(2, positions(data, null, 2))));
            assertEquals(List.of(2L), ids());
        }

        @Test
        void testAPositionDeleteRowWithoutAPathIsCorrupt() {
            final var data = data(List.of(1L), null);
            final var location = made.data("bad.parquet", table(List.of(field("file_path", DataType.STRING, PATH),
                    field("pos", DataType.INT64, POS)),
                    List.of(Collections.singletonList((String) null), List.of(0L))));
            commit(List.of(at(1, data)), List.of(at(1, file(Plan.POSITION, location, 1, null, null))));
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()),
                    Kind.CORRUPT);
            assertEquals("Iceberg position-delete file " + location + " has a row without a file_path and pos "
                    + "(corrupt delete file)", error.message());
        }

        @Test
        void testAPositionDeleteOutsideTheRootIsDenied() {
            final var data = data(List.of(1L), null);
            final var location = made.data("out.parquet", table(List.of(field("file_path", DataType.STRING, PATH),
                    field("pos", DataType.INT64, POS)),
                    List.of(List.of("mem://test/elsewhere/x.parquet"),
                            List.of(0L))));
            commit(List.of(at(1, data)), List.of(at(1, file(Plan.POSITION, location, 1, null, null))));
            failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()), Kind.DENIED);
        }
    }

    // --- equality deletes ---------------------------------------------------------------------------------------

    @Nested
    class Equalities {

        @Test
        void testAnEqualityDeleteAppliesOnlyToOlderDataFiles() {
            final var older = data(List.of(1L, 2L), null);
            final var same = data(List.of(1L, 3L), null);
            final var newer = data(List.of(1L, 4L), null);
            commit(manifest(false, Plan.DATA, List.of(at(1, older), at(2, same), at(3, newer))),
                    manifest(false, Plan.EQUALITY, List.of(at(2, equalities(List.of(1L), null)))));
            assertEquals(List.of(2L, 1L, 3L, 1L, 4L), ids());
        }

        @Test
        void testAnEqualityDeleteIsScopedToItsPartition() {
            final var one = data(List.of(1L, 2L), 1L);
            final var two = data(List.of(1L, 2L), 2L);
            commit(manifest(true, Plan.DATA, List.of(at(1, one), at(1, two))),
                    manifest(true, Plan.EQUALITY, List.of(at(2, equalities(List.of(1L), 1L)))));
            assertEquals(List.of(2L, 1L, 2L), ids());
        }

        @Test
        void testAnUnpartitionedSpecsEqualityDeleteAppliesTableWide() {
            final var one = data(List.of(1L, 2L), 1L);
            final var two = data(List.of(1L, 2L), 2L);
            commit(manifest(true, Plan.DATA, List.of(at(1, one), at(1, two))),
                    manifest(false, Plan.EQUALITY, List.of(at(2, equalities(List.of(1L), null)))));
            assertEquals(List.of(2L, 2L), ids());
        }

        // The Iceberg spec's rule, a NULL delete value matching a NULL row value; it is not SQL's.

        @Test
        void testANullDeleteKeyMatchesANullRowValue() {
            final var data = data(Arrays.asList(1L, null, 2L), null);
            commit(manifest(false, Plan.DATA, List.of(at(1, data))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, equalities(Collections.singletonList((Long) null), null)))));
            assertEquals(List.of(1L, 2L), ids());
        }

        @Test
        void testANonNullDeleteKeyLeavesANullRowValue() {
            final var data = data(Arrays.asList(1L, null), null);
            commit(manifest(false, Plan.DATA, List.of(at(1, data))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, equalities(List.of(1L), null)))));
            assertEquals(Collections.singletonList((Object) null), ids());
        }

        @Test
        void testANullDeleteKeyMatchesEveryRowOfAFileLackingTheColumn() {
            // The file lacks name (id 2), so it reads NULL there, as the Iceberg spec reads a column a file lacks.
            final var location = made.data("lacks.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L, 2L))));
            final var lacks = file(Plan.DATA, location, 2, null, null);
            final var full = data(List.of(3L), null);
            commit(manifest(false, Plan.DATA, List.of(at(1, lacks), at(1, full))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, equalities(List.of(field("name", DataType.STRING, 2)),
                            List.of(Collections.singletonList((String) null)), null, List.of(2))))));
            assertEquals(List.of(3L), ids());
        }

        @Test
        void testACompositeKeyMatchesOnlyRowsEqualInEveryPart() {
            final var data = data(List.of(1L, 2L), null);
            commit(manifest(false, Plan.DATA, List.of(at(1, data))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, equalities(List.of(field("id", DataType.INT64, 1),
                            field("name", DataType.STRING, 2)), List.of(List.of(1L, 2L), List.of("n1", "x")), null,
                            List.of(1, 2))))));
            assertEquals(List.of(2L), ids());
        }

        @Test
        void testDeletesOfOneSignatureAreMergedIntoOneKeySet() {
            final var data = data(List.of(1L, 2L, 3L), null);
            commit(manifest(false, Plan.DATA, List.of(at(1, data))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, equalities(List.of(1L), null)), at(3, equalities(List.of(2L), null)))));
            assertEquals(List.of(3L), ids());
            final var metadata = ok(new IcebergReader(DEFAULTS).metadata(storage, root));
            final var plan = Planner.plan(storage, root, metadata, DEFAULTS, null);
            final var groups = Deletes.index(storage, plan, DEFAULTS).of(plan.data().getFirst()).groups();
            assertEquals(1, groups.size());
            assertEquals(new HashSet<>(List.of(new Key(List.of(1L)), new Key(List.of(2L)))), groups.getFirst()
                    .keys());
        }

        @Test
        void testAnEqualityDeleteMatchesByFieldIdAcrossARename() {
            final var location = made.data("old.parquet", table(List.of(field("old", DataType.INT64, 1),
                    field("name", DataType.STRING, 2)), List.of(List.of(1L, 2L), List.of("a", "b"))));
            final var data = file(Plan.DATA, location, 2, null, null);
            commit(manifest(false, Plan.DATA, List.of(at(1, data))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, equalities(List.of(field("older", DataType.INT64, 1)), List.of(List.of(2L)), null,
                            List.of(1))))));
            assertEquals(List.of(1L), ids());
        }

        @Test
        void testAnEqualityDeleteAppliesWhenItsKeyIsNotSelected() {
            final var data = data(List.of(1L, 2L), null);
            commit(manifest(false, Plan.DATA, List.of(at(1, data))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, equalities(List.of(1L), null)))));
            final var table = ok(new IcebergReader(DEFAULTS).read(storage, root, new ScanOptions(null, null,
                    List.of("name"), null, null)));
            assertEquals(List.of("name"), table.schema().names());
            assertEquals(List.of(Map.of("name", "n2")), table.rows());
        }

        @Test
        void testAnEqualityDeleteLackingItsColumnIsCorrupt() {
            final var data = data(List.of(1L), null);
            final var delete = equalities(List.of(field("name", DataType.STRING, 2)), List.of(List.of("x")), null,
                    List.of(1));
            commit(manifest(false, Plan.DATA, List.of(at(1, data))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, delete))));
            final var error = failsWith(new IcebergReader(DEFAULTS).read(storage, root, ScanOptions.defaults()),
                    Kind.CORRUPT);
            assertEquals("Iceberg equality-delete file " + delete.path() + " does not contain "
                    + "its declared equality field id 1 (\"id\"): corrupt delete file", error.message());
        }
    }

    // --- the caps -----------------------------------------------------------------------------------------------

    @Nested
    class Caps {

        @Test
        void testTheDeleteIndexesOverTheBudgetAreALimit() {
            final var data = data(List.of(1L, 2L), null);
            commit(List.of(at(1, data)), List.of(at(1, positions(data, null, 0))));
            final var options = DEFAULTS.toBuilder().budget(100).build();
            final var error = failsWith(new IcebergReader(options).read(storage, root, ScanOptions.defaults()),
                    Kind.LIMIT);
            assertEquals("Iceberg delete indexes exceed the 100-byte budget (position + equality deletes resident "
                    + "together); the table needs compaction or a larger deleteBudgetBytes", error.message());
            assertEquals(List.of(2L), ids(DEFAULTS.toBuilder().budget(136).build(), ScanOptions.defaults()));
        }

        @Test
        void testTheEqualityKeysAreChargedToTheBudget() {
            final var data = data(List.of(1L, 2L), null);
            commit(manifest(false, Plan.DATA, List.of(at(1, data))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, equalities(List.of(1L, 2L), null)))));
            // Each one-part key of a long costs 48 + 16 bytes.
            assertEquals(List.of(), ids(DEFAULTS.toBuilder().budget(128).build(), ScanOptions.defaults()));
            failsWith(new IcebergReader(DEFAULTS.toBuilder().budget(127).build()).read(storage, root,
                    ScanOptions.defaults()), Kind.LIMIT);
        }

        @Test
        void testTheEqualityKeysCountAgainstTheEntriesCap() {
            final var data = data(List.of(1L), null);
            commit(manifest(false, Plan.DATA, List.of(at(1, data))), manifest(false, Plan.EQUALITY,
                    List.of(at(2, equalities(List.of(1L, 2L, 3L, 4L, 5L), null)))));
            final var error = failsWith(new IcebergReader(DEFAULTS.toBuilder().entries(4L).build()).read(storage,
                    root, ScanOptions.defaults()), Kind.LIMIT);
            assertEquals("Iceberg equality-delete key set exceeds entries=4 keys across all delete files; "
                    + "pass IcebergOptions.builder().entries(null) to allow it or compact the table", error.message());
            assertEquals(List.of(), ids(DEFAULTS.toBuilder().entries(5L).build(), ScanOptions.defaults()));
            assertEquals(List.of(), ids(DEFAULTS.toBuilder().entries(null).build(), ScanOptions.defaults()));
        }

        @Test
        void testATableWithNoDataFileReadsNoDeleteFile() {
            final var location = made.data("absent.parquet", table(List.of(field("id", DataType.INT64, 1)),
                    List.of(List.of(1L))));
            ok(storage.delete(location));
            commit(manifest(false, Plan.POSITION, List.of(at(1, file(Plan.POSITION, location, 1, null, null)))));
            assertEquals(List.of(), ids());
        }
    }
}
