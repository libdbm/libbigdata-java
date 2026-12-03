package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.DEFAULTS;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.STORAGE;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.data;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.live;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.metadata;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.mutations;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.plan;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.snapshots;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.summary;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.write;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergWriter#replace}: a table's data files replaced by files the caller wrote holding their rows, in one
 * {@code replace} snapshot, decided against the snapshot the caller read; the position deletes of removed files
 * dropped with them; and every refused replace committing nothing.
 */
@Timeout(60)
class ReplaceTests {

    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);

    @TempDir
    private Path path;

    @TempDir
    private Path outside;

    private Location root;

    /**
     * The data files of the three appends, in order.
     */
    private final List<Location> files = new ArrayList<>();

    /**
     * Three appends of three rows each: three data files, ids 0 to 8.
     */
    @BeforeEach
    void setup() {
        root = Location.file(path.toString());
        for (final var ids : List.of(range(0, 3), range(3, 6), range(6, 9))) {
            write(root, rows(ids));
            final var added = new HashSet<>(data(root));
            added.removeAll(files);
            files.add(added.iterator().next());
        }
    }

    /**
     * {@link DeleteTests#rows} of {@code ids}, with the table's field ids.
     */
    static Table identified(final long... ids) {
        final var table = rows(ids);
        final var fields = new ArrayList<Field>();
        for (var i = 0; i < table.schema().fields().size(); i++) {
            fields.add(table.schema().fields().get(i).withId(i + 1));
        }
        return ok(Table.of("t", table.columns(), new Schema(fields)));
    }

    /**
     * Writes {@code table} at {@code directory}/{@code name}.
     */
    static IcebergFile file(final Path directory, final String name, final Table table) {
        final var location = Location.file(directory.resolve(name).toString());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(STORAGE, location, table));
        return new IcebergFile(location, Map.of());
    }

    /**
     * The table's current snapshot id.
     */
    private long current() {
        return current(path);
    }

    /**
     * The current snapshot id of the local table at {@code path}.
     */
    static long current(final Path path) {
        return ((Number) metadata(path).get("current-snapshot-id")).longValue();
    }

    private static long[] range(final long from, final long to) {
        return LongStream.range(from, to).toArray();
    }

    @Test
    void testThreeFilesAreReplacedByOne() {
        final var base = current();
        final var removed = List.copyOf(data(root));
        assertEquals(3, removed.size());
        final var added = file(path.resolve("data"), "compacted.parquet", identified(range(0, 9)));
        final var options = DEFAULTS.toBuilder().summary(Map.of("app.job", "compact")).build();
        ok(new IcebergWriter(options).replace(STORAGE, root, base, List.of(added), removed));
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), live(root));
        assertEquals(1, data(root).size());
        assertTrue(data(root).iterator().next().toString().endsWith("compacted.parquet"));
        final var summary = summary(path);
        assertEquals("replace", summary.get("operation"));
        assertEquals("1", summary.get("added-data-files"));
        assertEquals("3", summary.get("deleted-data-files"));
        assertEquals("9", summary.get("added-records"));
        assertEquals("9", summary.get("deleted-records"));
        assertEquals("0", summary.get("removed-delete-files"));
        assertEquals("9", summary.get("total-records"));
        assertEquals("1", summary.get("total-data-files"));
        assertEquals("compact", summary.get("app.job"));
        assertEquals(base, ((Number) snapshots(path).getLast().get("parent-snapshot-id")).longValue());
    }

    @Test
    void testTimeTravelReadsTheReplacedFiles() {
        final var base = current();
        final var removed = List.copyOf(data(root));
        ok(WRITER.replace(STORAGE, root, base, List.of(file(path.resolve("data"), "compacted.parquet",
                identified(range(0, 9)))), removed));
        final var before = DEFAULTS.toBuilder().snapshot(base).build();
        final var read = ok(new IcebergReader(before).read(STORAGE, root, ScanOptions.defaults()));
        assertEquals(9, read.size());
        assertEquals(3, Planner.plan(STORAGE, root, ok(new IcebergReader(before).metadata(STORAGE, root)), before,
                null).data().size());
    }

    @Test
    void testAReplaceThatAppliedDeletesWritesFewerRows() {
        // A compaction that dropped rows 4 and 5 (deleted, say, by a predicate it applied) records the counts as
        // they are, not compared.
        final var base = current();
        ok(WRITER.replace(STORAGE, root, base, List.of(file(path.resolve("data"), "compacted.parquet",
                identified(0, 1, 2, 3, 6, 7, 8))), List.copyOf(data(root))));
        assertEquals(List.of(0L, 1L, 2L, 3L, 6L, 7L, 8L), live(root));
        assertEquals("7", summary(path).get("added-records"));
        assertEquals("9", summary(path).get("deleted-records"));
    }

    @Test
    void testPositionDeletesOfRemovedFilesAreDropped() {
        Tables.properties(path, Map.of("write.delete.mode", "merge-on-read"));
        ok(mutations(root).delete(ids(id -> id == 1 || id == 4), null));
        assertEquals(2, plan(root).positions().size());
        final var base = current();
        ok(WRITER.replace(STORAGE, root, base, List.of(file(path.resolve("data"), "compacted.parquet",
                identified(0, 2, 3, 5, 6, 7, 8))), List.copyOf(data(root))));
        assertEquals(List.of(0L, 2L, 3L, 5L, 6L, 7L, 8L), live(root));
        assertEquals(0, plan(root).positions().size());
        assertEquals("2", summary(path).get("removed-delete-files"));
    }

    @Test
    void testAPositionDeleteOfAKeptFileIsKept() {
        Tables.properties(path, Map.of("write.delete.mode", "merge-on-read"));
        ok(mutations(root).delete(ids(id -> id == 1 || id == 7), null));
        // The files holding 0 to 5 replaced; the one holding 6 to 8, and its delete of 7, kept.
        ok(WRITER.replace(STORAGE, root, current(), List.of(file(path.resolve("data"), "compacted.parquet",
                identified(0, 2, 3, 4, 5))), files.subList(0, 2)));
        assertEquals(List.of(0L, 2L, 3L, 4L, 5L, 6L, 8L), live(root));
        assertEquals(1, plan(root).positions().size());
        assertEquals("1", summary(path).get("removed-delete-files"));
    }

    @Test
    void testAReplaceAfterAnAppendCommitsOnTheNewHead() {
        final var base = current();
        final var removed = List.copyOf(data(root));
        write(root, rows(20, 21));
        write(root, rows(22));
        ok(WRITER.replace(STORAGE, root, base, List.of(file(path.resolve("data"), "compacted.parquet",
                identified(range(0, 9)))), removed));
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 20L, 21L, 22L), live(root));
        assertEquals(3, data(root).size());
        assertEquals("12", summary(path).get("total-records"));
    }

    /**
     * Asserts a replace of every file, decided against the snapshot before a DELETE of {@code deleted} under
     * {@code mode}, is CONFLICT and commits nothing: built on the DELETE, it would restore the row.
     */
    private void conflicts(final String mode, final long deleted) {
        final var base = current();
        final var removed = List.copyOf(data(root));
        Tables.properties(path, Map.of("write.delete.mode", mode));
        ok(mutations(root).delete(ids(id -> id == deleted), null));
        final var expected = live(root);
        final var count = snapshots(path).size();
        failsWith(WRITER.replace(STORAGE, root, base, List.of(file(path.resolve("data"), "compacted.parquet",
                identified(range(0, 9)))), removed), Kind.CONFLICT, "changed since snapshot " + base);
        assertEquals(count, snapshots(path).size());
        assertEquals(expected, live(root));
    }

    @Test
    void testAReplaceAfterACopyOnWriteDeleteIsAConflict() {
        // The delete rewrote the file holding 4, so a removed file is no longer live.
        conflicts("copy-on-write", 4);
    }

    @Test
    void testAReplaceAfterAMergeOnReadDeleteIsAConflict() {
        // Every removed file is still live; the delete of 1 applies to one of them.
        conflicts("merge-on-read", 1);
    }

    @Test
    void testAReplaceAfterAnotherReplaceIsAConflict() {
        final var base = current();
        ok(WRITER.replace(STORAGE, root, base, List.of(file(path.resolve("data"), "first.parquet",
                identified(range(0, 6)))), files.subList(0, 2)));
        failsWith(WRITER.replace(STORAGE, root, base, List.of(file(path.resolve("data"), "second.parquet",
                identified(range(6, 9)))), files.subList(2, 3)), Kind.CONFLICT);
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), live(root));
    }

    /**
     * A filesystem backend whose first build runs {@code race}, a commit of its own, after building its metadata: that
     * attempt's publish loses its version, and the backend builds again on the new head. {@code builds} counts the
     * builds.
     */
    private static IcebergBackend racing(final AtomicInteger builds, final Runnable race) {
        final var inner = IcebergBackend.filesystem();
        return new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                    final Location root,
                    final boolean oversized) {
                return inner.current(storage, root, oversized);
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location root, final Build build,
                    final boolean oversized) {
                return inner.commit(storage, root, (previous, version) -> {
                    final var metadata = build.metadata(previous, version);
                    if (builds.getAndIncrement() == 0) {
                        race.run();
                    }
                    return metadata;
                }, oversized);
            }
        };
    }

    /**
     * The names of the manifests the table's current snapshot lists.
     */
    private Set<String> listed() {
        final var names = new HashSet<String>();
        for (final var manifest : Manifests.prior(STORAGE, root, metadata(path), AvroOptions.defaults(), false)) {
            names.add(Path.of(manifest.path().replaceFirst("^file:", "")).getFileName().toString());
        }
        return names;
    }

    /**
     * The names of the manifests a replace rewrote, as the table's {@code metadata/} holds them.
     */
    private Set<String> rewritten() {
        try (Stream<Path> files = Files.list(path.resolve("metadata"))) {
            return files.map(file -> file.getFileName().toString()).filter(name -> name.matches(".*-r\\d+\\.avro"))
                    .collect(Collectors.toSet());
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @Test
    void testAReplaceThatLosesItsPublishToAnAppendIsBuiltAgainOnIt() {
        final var base = current();
        final var builds = new AtomicInteger();
        final var options = DEFAULTS.toBuilder().backend(racing(builds, () -> write(root, rows(20, 21)))).build();
        ok(new IcebergWriter(options).replace(STORAGE, root, base, List.of(file(path.resolve("data"),
                "compacted.parquet", identified(range(0, 9)))), List.copyOf(data(root))));
        assertEquals(2, builds.get());
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 20L, 21L), live(root));
        assertEquals(2, data(root).size());
        assertEquals("replace", summary(path).get("operation"));
        // The append landed between the attempts, so the replace's parent is the append's snapshot.
        final var snapshots = snapshots(path);
        assertEquals("append", ((Map<?, ?>) snapshots.get(snapshots.size() - 2).get("summary")).get("operation"));
        // The first attempt's rewritten manifests were deleted: each one left is listed.
        assertEquals(3, rewritten().size());
        assertTrue(listed().containsAll(rewritten()), () -> listed() + " lacks some of " + rewritten());
    }

    @Test
    void testAReplaceThatLosesItsPublishToADeleteIsAConflict() {
        Tables.properties(path, Map.of("write.delete.mode", "merge-on-read"));
        final var base = current();
        final var builds = new AtomicInteger();
        final var race = (Runnable) () -> ok(mutations(root).delete(ids(id -> id == 1), null));
        final var options = DEFAULTS.toBuilder().backend(racing(builds, race)).build();
        failsWith(new IcebergWriter(options).replace(STORAGE, root, base, List.of(file(path.resolve("data"),
                "compacted.parquet", identified(range(0, 9)))), List.copyOf(data(root))), Kind.CONFLICT,
                "changed since snapshot " + base);
        assertEquals(2, builds.get());
        // The delete stands, and nothing of the replace is left.
        assertEquals(List.of(0L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), live(root));
        assertEquals("delete", summary(path).get("operation"));
        assertEquals(Set.of(), rewritten());
    }

    @Test
    void testAnInvalidReplaceCommitsNothing() {
        final var base = current();
        final var removed = List.copyOf(data(root));
        final var added = file(path.resolve("data"), "compacted.parquet", identified(range(0, 9)));
        final var count = snapshots(path).size();
        failsWith(WRITER.replace(STORAGE, root, base, List.of(), List.of()), Kind.INVALID,
                "An Iceberg replace needs a file to add or remove");
        failsWith(WRITER.replace(STORAGE, root, base, List.of(added, added), removed), Kind.INVALID, "twice");
        failsWith(WRITER.replace(STORAGE, root, base, List.of(added), List.of(removed.getFirst(),
                removed.getFirst())), Kind.INVALID, "twice");
        failsWith(WRITER.replace(STORAGE, root, base, List.of(added), List.of(added.location())), Kind.INVALID,
                "both adds and removes");
        failsWith(WRITER.replace(STORAGE, root, 12345L, List.of(added), removed), Kind.INVALID,
                "has no snapshot 12345");
        final var stray = file(path.resolve("data"), "stray.parquet", identified(9));
        failsWith(WRITER.replace(STORAGE, root, base, List.of(added), List.of(stray.location())), Kind.INVALID,
                "is not a live data file of the table");
        final var wrong = Location.file(path.resolve("data").resolve("other.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(STORAGE, wrong, ok(Table.rows("t",
                List.of(Map.<String, Object>of("x", "y"))))));
        failsWith(WRITER.replace(STORAGE, root, base, List.of(new IcebergFile(wrong, Map.of())), removed),
                Kind.SCHEMA, "Iceberg replace of ");
        failsWith(WRITER.replace(STORAGE, root, base, List.of(file(outside, "far.parquet", identified(range(0, 9)))),
                removed), Kind.DENIED);
        failsWith(WRITER.replace(STORAGE, root, base, List.of(new IcebergFile(Location.file(path.resolve("data")
                .resolve("none.parquet").toString()), Map.of())), removed), Kind.MISSING);
        assertEquals(count, snapshots(path).size());
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), live(root));
        assertEquals(removed.size(), data(root).size());
        final var empty = Location.file(outside.resolve("none").toString());
        failsWith(WRITER.replace(STORAGE, empty, base, List.of(added), removed), Kind.MISSING);
    }
}
