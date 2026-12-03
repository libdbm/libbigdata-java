package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.delta.DeltaMutations;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergScan} and {@link IcebergFormat}: partition and statistics pruning, the format at a location, NaN above
 * every number in statistics pruning (the NaN row returned for &gt; and &gt;=), and a read projecting before the byte
 * cap applies. Also: the format's name, extensions and {@code holds}, the scan's label, schema, columns and filter, the
 * {@link IcebergOptions} and the {@link IcebergCatalog} a {@link Context} carries, the snapshot resolved when each scan
 * starts, and a scan pinned to metadata read earlier.
 */
@Timeout(60)
class ScanTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final LocalStorage LOCAL = new LocalStorage();
    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);

    @TempDir
    Path directory;

    private SQLEngine engine;

    /**
     * One row of {@code pairs}, names and values alternating.
     */
    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    /**
     * A table of {@code schema} holding {@code rows}.
     */
    private static Table table(final Schema schema, final List<Map<String, Object>> rows) {
        return ok(Table.rows("t", rows, schema));
    }

    /**
     * A required INT64 {@code id} column of {@code ids}.
     */
    private static Table ids(final long... ids) {
        return table(new Schema(List.of(Field.of("id", DataType.INT64, false))), LongStream.of(ids)
                .mapToObj(id -> row("id", id)).toList());
    }

    /**
     * The ids of {@code table}, sorted.
     */
    private static List<Long> ids(final Table table) {
        return table.column("id").value().orElseThrow().values().stream().map(Long.class::cast).sorted().toList();
    }

    private static Table read(final IcebergScan scan) {
        return ok(scan.read(ScanOptions.defaults()));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Path path() {
        return directory.resolve("t");
    }

    private Location root() {
        return Location.file(path().toString());
    }

    @Test
    void testDeltaIcebergBothOrNeither() {
        final var formats = Formats.installed();
        final var delta = Location.file(directory.resolve("delta").toString());
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, delta, ids(0)));
        assertInstanceOf(DeltaMutations.class, ok(formats.mutations(LOCAL, delta, Context.empty())));
        final var ice = Location.file(directory.resolve("ice").toString());
        ok(WRITER.write(LOCAL, ice, ids(0)));
        assertInstanceOf(IcebergMutations.class, ok(formats.mutations(LOCAL, ice, Context.empty())));
        // A UniForm table has both; Delta is its source of truth.
        final var both = Location.file(directory.resolve("both").toString());
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, both, ids(0)));
        ok(WRITER.write(LOCAL, both, ids(0)));
        assertInstanceOf(DeltaMutations.class, ok(formats.mutations(LOCAL, both, Context.empty())));
        assertInstanceOf(DeltaMutations.class, ok(formats.mutations(LOCAL,
                Location.file(directory.resolve("empty").toString()), Context.empty())));
    }

    // The format at a location

    @Test
    void testParquetDeltaAndIcebergReturnTheNaNRowForAnd() {
        final var root = Location.file(directory.toString());
        final var table = table(new Schema(List.of(Field.of("x", DataType.FLOAT64))), List.of(row("x", 1.0),
                row("x", Double.NaN)));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, ok(root.child("n.parquet")), table));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, ok(root.child("delta")), table));
        ok(WRITER.write(LOCAL, ok(root.child("ice")), table));
        try (var lake = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(LOCAL, root)))
                .readOnly(false).build()))) {
            for (final var from : List.of("'" + directory.resolve("n.parquet") + "'",
                    "'" + directory.resolve("delta") + "'", "'" + directory.resolve("ice") + "'")) {
                for (final var where : List.of("x > 5", "x >= 5", "x = CAST('NaN' AS DOUBLE)")) {
                    final var rows = ok(lake.execute("SELECT x FROM " + from + " WHERE " + where)).rows();
                    assertEquals(1, rows.size(), from + " WHERE " + where);
                    assertTrue(((Double) rows.getFirst().get("x")).isNaN());
                }
            }
            for (final var from : List.of("'" + directory.resolve("delta") + "'",
                    "'" + directory.resolve("ice") + "'")) {
                ok(lake.execute("DELETE FROM " + from + " WHERE x > 5"));
                final var left = ok(lake.execute("SELECT x FROM " + from)).rows();
                assertEquals(List.of(1.0), left.stream().map(found -> found.get("x")).toList(), from);
            }
        }
    }

    // NaN is above every number in statistics pruning

    @Test
    void testReadProjectsBeforeTheByteCapApplies() {
        // Five rows of a small id and a wide text column.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 1L; i <= 5; i++) {
            rows.add(row("id", i, "text", "x".repeat(10_000)));
        }
        ok(WRITER.write(LOCAL, root(), table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("text", DataType.STRING, false))), rows)));
        final var scan = ok(Formats.installed().open(LOCAL, root(), Context.empty()));
        final var table = ok(scan.read(ScanOptions.builder().projection(List.of("id")).maxBytes(10_000L).build()));
        assertEquals(List.of("id"), table.schema().names());
    }

    // A read projects before the byte cap applies

    @Test
    void testTheFormatHoldsADirectoryWhoseMetadataListsAMetadataFile() throws Exception {
        final var format = new IcebergFormat();
        assertEquals("iceberg", format.name());
        assertTrue(format.extensions().isEmpty());
        assertEquals(false, ok(format.holds(LOCAL, root())));
        // A metadata directory holding no metadata file is no table.
        Files.createDirectories(path().resolve("metadata"));
        Files.writeString(path().resolve("metadata/version-hint.text"), "1");
        assertEquals(false, ok(format.holds(LOCAL, root())));
        ok(WRITER.write(LOCAL, root(), ids(1, 2)));
        assertEquals(true, ok(format.holds(LOCAL, root())));
        assertEquals(true, ok(Formats.installed().table(LOCAL, root())));
        // Registered after Delta, so a UniForm table is Delta's.
        final var names = Formats.installed().names();
        assertTrue(names.indexOf("delta") < names.indexOf("iceberg"), names.toString());
    }

    // The format, the scan and the snapshot it resolves

    @Test
    void testTheScanIsLabelledAndReadsItsSchemaFromTheMetadata() {
        ok(WRITER.write(LOCAL, root(), table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                Field.of("name", DataType.STRING))), List.of(row("id", 1L, "name", "a"), row("id", 2L, "name", "b")))));
        final var scan = IcebergScan.builder(LOCAL, root()).columns(List.of("id")).build();
        assertEquals("Iceberg table " + root(), scan.label());
        assertEquals(List.of("id", "name"), ok(scan.schema()).orElseThrow().names());
        assertEquals(List.of("id"), read(scan).schema().names());
        failsWith(scan.read(ScanOptions.builder().maxRows(1L).build()), Kind.LIMIT, "Iceberg table " + root());
        failsWith(IcebergScan.builder(LOCAL, Location.file(directory.resolve("none").toString())).build().schema(),
                Kind.MISSING, "Not an Iceberg table (no current metadata)");
    }

    @Test
    void testTheScansFilterAndTheCallersBothHold() {
        ok(WRITER.write(LOCAL, root(), ids(1, 2)));
        ok(WRITER.write(LOCAL, root(), ids(3, 4)));
        final var scan = IcebergScan.builder(LOCAL, root()).filter(RowFilter.compare("id", FilterOp.GE, 3L)).build();
        assertEquals(List.of(3L, 4L), ids(read(scan)));
        final var none = ok(scan.read(ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.LE, 2L))
                .build()));
        assertEquals(0, none.size());
        failsWith(scan.read(ScanOptions.builder().filter(RowFilter.compare("nope", FilterOp.EQ, 1L)).build()),
                Kind.INVALID, "Unknown filter column(s) nope");
    }

    @Test
    void testTheContextsOptionsChooseTheSnapshot() {
        ok(WRITER.write(LOCAL, root(), ids(1)));
        ok(WRITER.write(LOCAL, root(), ids(2)));
        final var formats = Formats.installed();
        final var latest = ok(formats.open(LOCAL, root(), Context.empty()));
        assertInstanceOf(IcebergScan.class, latest);
        final var metadata = ok(IcebergCatalog.filesystem().current(LOCAL, root(), false)).orElseThrow();
        @SuppressWarnings("unchecked")
        final var snapshots = (List<Map<String, Object>>) metadata.json().get("snapshots");
        final var first = ((Number) snapshots.getFirst().get("snapshot-id")).longValue();
        final var old = ok(formats.open(LOCAL, root(), Context.of(DEFAULTS.toBuilder().snapshot(first).build())));
        assertEquals(List.of(1L), ids(ok(old.read(ScanOptions.defaults()))));
        assertEquals(List.of(1L, 2L), ids(ok(latest.read(ScanOptions.defaults()))));
        // The current snapshot is resolved when each scan starts.
        ok(WRITER.write(LOCAL, root(), ids(3)));
        assertEquals(List.of(1L, 2L, 3L), ids(ok(latest.read(ScanOptions.defaults()))));
        failsWith(ok(formats.open(LOCAL, root(), Context.of(DEFAULTS.toBuilder().entries(0L).build())))
                .read(ScanOptions.defaults()), Kind.INVALID);
    }

    @Test
    void testTheContextsCatalogGivesTheCurrentMetadata() {
        ok(WRITER.write(LOCAL, root(), ids(1)));
        final var metadata = ok(IcebergCatalog.filesystem().current(LOCAL, root(), false)).orElseThrow();
        ok(WRITER.write(LOCAL, root(), ids(2)));
        final IcebergCatalog catalog = (storage, at, oversized) -> Result.ok(Optional.of(metadata));
        final var scan = ok(Formats.installed().open(LOCAL, root(), Context.of(catalog)));
        assertEquals(List.of(1L), ids(ok(scan.read(ScanOptions.defaults()))));
        assertEquals(List.of(1L, 2L), ids(ok(ok(Formats.installed().open(LOCAL, root(), Context.empty()))
                .read(ScanOptions.defaults()))));
    }

    @Test
    void testAPinnedScanReadsItsMetadataWhateverCommitsMeanwhile() {
        ok(WRITER.write(LOCAL, root(), ids(1)));
        final var metadata = ok(new IcebergReader(DEFAULTS).metadata(LOCAL, root()));
        ok(WRITER.write(LOCAL, root(), ids(2)));
        final var pinned = IcebergScan.builder(LOCAL, root()).metadata(metadata).build();
        assertEquals(List.of(1L), ids(read(pinned)));
        ok(WRITER.write(LOCAL, root(), ids(3)));
        assertEquals(List.of(1L), ids(read(pinned)));
        assertEquals(Set.of(1L, 2L, 3L), Set.copyOf(ids(read(IcebergScan.builder(LOCAL, root()).build()))));
    }

    @Nested
    class ScanWithPartitionAndStatsPrune {

        private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
                Field.of("part", DataType.STRING), Field.of("v", DataType.STRING)));

        private static Table rows(final String part, final long... ids) {
            return table(SCHEMA, LongStream.of(ids).mapToObj(id -> row("id", id, "part", part, "v", "v" + id))
                    .toList());
        }

        /**
         * Three appends, one partition and one manifest each: a holds ids 0..9, b 10..19, c 20..29.
         */
        private void partitioned() {
            final var writer = new IcebergWriter(DEFAULTS.toBuilder().partitions(List.of("part")).build());
            final var parts = List.of("a", "b", "c");
            for (var i = 0; i < parts.size(); i++) {
                ok(writer.write(LOCAL, root(), rows(parts.get(i), LongStream.range(i * 10L, i * 10L + 10)
                        .toArray())));
            }
        }

        private Query query(final String sql) {
            final var manifests = Counters.current().manifests.get();
            final var footers = Counters.current().footers.get();
            final var table = ok(engine.execute(sql));
            return new Query(table.rows(), Counters.current().manifests.get() - manifests,
                    Counters.current().footers.get() - footers);
        }

        private Query select(final String where) {
            return query("SELECT id, part, v FROM '" + path() + "' WHERE " + where + " ORDER BY id");
        }

        private List<Map<String, Object>> eager(final Predicate<Map<String, Object>> where) {
            final var table = ok(new IcebergReader(DEFAULTS).read(LOCAL, root(), ScanOptions.defaults()));
            return table.rows().stream().filter(where).map(found -> row("id", found.get("id"), "part",
                    found.get("part"), "v", found.get("v"))).sorted(Comparator.comparing(
                            found -> (Long) found
                                    .get("id")))
                    .toList();
        }

        @Test
        void testTheManifestListRecordsPartitionSummaries() {
            partitioned();
            final var metadata = ok(IcebergCatalog.filesystem().current(LOCAL, root(), false)).orElseThrow();
            @SuppressWarnings("unchecked")
            final var snapshots = (List<Map<String, Object>>) metadata.json().get("snapshots");
            final var list = Location.file(URI.create((String) snapshots.getLast().get("manifest-list")).getPath());
            final var bounds = new ArrayList<String>();
            try (var manifests = Manifests.list(LOCAL, list, AvroOptions.defaults())) {
                manifests.forEach(manifest -> manifest.partitions().forEach(summary -> bounds.add(List.of(
                        summary.nulls(), new String(summary.lower(), StandardCharsets.UTF_8),
                        new String(summary.upper(), StandardCharsets.UTF_8)).toString())));
            }
            assertEquals(List.of("[false, a, a]", "[false, b, b]", "[false, c, c]"), bounds.stream().sorted()
                    .toList());
        }

        @Test
        void testAPartitionFilterSkipsManifestsAndFiles() {
            partitioned();
            final var result = select("part = 'a'");
            assertEquals(1, result.manifests());
            assertEquals(1, result.files());
            assertEquals(eager(found -> "a".equals(found.get("part"))), result.rows());
            assertEquals(10, result.rows().size());
        }

        @Test
        void testColumnBoundsPruneFilesWhoseRangeCannotMatch() {
            partitioned();
            final var result = select("id >= 25");
            assertEquals(3, result.manifests());
            assertEquals(1, result.files());
            assertEquals(eager(found -> (Long) found.get("id") >= 25), result.rows());
        }

        @Test
        void testAFilterNothingCanMatchReadsNoManifestOrFile() {
            partitioned();
            final var result = select("part = 'z'");
            assertEquals(0, result.manifests());
            assertEquals(0, result.files());
            assertTrue(result.rows().isEmpty());
        }

        @Test
        void testAnUnprunableFilterReadsEveryFileAndMatches() {
            partitioned();
            final var result = select("v <> 'v3'");
            assertEquals(3, result.files());
            assertEquals(eager(found -> !"v3".equals(found.get("v"))), result.rows());
        }

        @Test
        void testAFilterOnAnUnselectedColumnStillFilters() {
            partitioned();
            final var result = query("SELECT v FROM '" + path() + "' WHERE id >= 25 ORDER BY v");
            assertEquals(LongStream.range(25, 30).mapToObj(id -> row("v", "v" + id)).toList(), result.rows());
        }

        @Test
        void testANaNRowSurvivesPruningFor() {
            // The first file holds [5.0, NaN]; the second only 5.0, with a NaN count of 0, so only the second can be
            // skipped.
            final var schema = new Schema(List.of(Field.of("x", DataType.FLOAT64)));
            for (final var values : List.of(List.of(5.0, Double.NaN), List.of(5.0, 5.0))) {
                ok(WRITER.write(LOCAL, root(), table(schema, values.stream().map(value -> row("x", value))
                        .toList())));
            }
            final var result = query("SELECT x FROM '" + path() + "' WHERE x <> 5");
            assertEquals(1, result.files());
            assertEquals(1, result.rows().size());
            assertTrue(((Double) result.rows().getFirst().get("x")).isNaN());
        }

        @Test
        void testAManifestSummaryPrunesOnlyWhenItRulesOutNaN() {
            // Partitioned by x, each append writes one manifest whose summary for x is [5, 5]; only the second
            // records contains_nan false.
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("x", DataType.FLOAT64)));
            final var writer = new IcebergWriter(DEFAULTS.toBuilder().partitions(List.of("x")).build());
            for (final var values : List.of(List.of(5.0, Double.NaN), List.of(5.0, 5.0))) {
                final var rows = new ArrayList<Map<String, Object>>();
                for (var i = 0; i < values.size(); i++) {
                    rows.add(row("id", (long) i, "x", values.get(i)));
                }
                ok(writer.write(LOCAL, root(), table(schema, rows)));
            }
            final var result = query("SELECT x FROM '" + path() + "' WHERE x <> 5");
            assertEquals(1, result.manifests());
            assertEquals(1, result.rows().size());
            assertTrue(((Double) result.rows().getFirst().get("x")).isNaN());
        }

        @Test
        void testARegisteredIcebergTableScansWithPruning() {
            partitioned();
            ok(engine.register("i", root()));
            final var result = query("SELECT id FROM i WHERE part = 'c' ORDER BY id");
            assertEquals(1, result.files());
            assertEquals(LongStream.range(20, 30).boxed().toList(), result.rows().stream().map(found -> found
                    .get("id")).toList());
        }

        private record Query(List<Map<String, Object>> rows, long manifests, long files) {
        }
    }
}
