package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.iceberg.internal.Deletes;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.LongFunction;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergMutations#delete}, both strategies: merge-on-read, copy-on-write, and copy-on-write over a file of
 * several batches; also an unknown strategy, the wrong arity, the statement run again after a lost race and the runs
 * running out, the instance's own entry points, and a rewrite of a {@code uuid}-bucketed table placing rows by their
 * 16 bytes. The helpers are shared with {@code UpdateTests} and {@code MergeTests}.
 */
@Timeout(120)
class DeleteTests {

    static final LocalStorage STORAGE = new LocalStorage();
    static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final AvroOptions AVRO = AvroOptions.defaults();

    private Path path;
    private Location root;

    /**
     * A table of {@code id}, a string {@code name} ({@code n<id>}) and {@code p = id % 3}.
     */
    static Table rows(final long... ids) {
        final var values = LongStream.of(ids).boxed().toList();
        return table(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, true),
                Field.of("p", DataType.INT64, false)),
                List.of(values, values.stream().map(id -> "n" + id).toList(),
                        values.stream().map(id -> id % 3).toList()));
    }

    /**
     * The ids 0 to {@code count} - 1.
     */
    static long[] range(final int count) {
        return LongStream.range(0, count).toArray();
    }

    /**
     * A {@link Mutations.Where} answering {@code test} for each row's {@code id}.
     */
    static Mutations.Where ids(final LongFunction<Boolean> test) {
        return chunk -> {
            final var answers = new ArrayList<Boolean>(chunk.size());
            for (final var id : chunk.column("id").value().orElseThrow().values()) {
                answers.add(test.apply((Long) id));
            }
            return BoolColumn.of("where", answers);
        };
    }

    /**
     * A {@link Mutations.Setter} of the string {@code name} giving {@code value} of each row.
     */
    static Mutations.Setter text(final String name, final BiFunction<Table, Integer, String> value) {
        return chunk -> {
            final var values = new ArrayList<String>(chunk.size());
            for (var i = 0; i < chunk.size(); i++) {
                values.add(value.apply(chunk, i));
            }
            return Columns.values(name, DataType.STRING, values);
        };
    }

    /**
     * A {@link Mutations.Setter} of the INT64 {@code name} giving {@code value} to every row.
     */
    static Mutations.Setter constant(final String name, final long value) {
        return chunk -> Columns.values(name, DataType.INT64, LongStream.range(0, chunk.size()).map(i -> value)
                .boxed().toList());
    }

    /**
     * Writes {@code table} at {@code root}, partitioned by {@code partitions}.
     */
    static long write(final Location root, final Table table, final String... partitions) {
        return ok(new IcebergWriter(DEFAULTS.toBuilder().partitions(List.of(partitions)).build()).write(STORAGE, root,
                table));
    }

    /**
     * The mutations of the table at {@code root}, with the default options.
     */
    static IcebergMutations mutations(final Location root) {
        return new IcebergMutations(STORAGE, root, DEFAULTS);
    }

    /**
     * The ids the table reads, sorted.
     */
    static List<Long> live(final Location root) {
        return read(root).rows().stream().map(row -> (Long) row.get("id")).sorted().toList();
    }

    /**
     * The table at {@code root}, read whole.
     */
    static Table read(final Location root) {
        return ok(new IcebergReader(DEFAULTS).read(STORAGE, root, ScanOptions.defaults()));
    }

    /**
     * The rows as {@code id name p}, sorted, none repeated.
     */
    static List<String> rows(final Location root) {
        final var out = read(root).rows().stream().map(row -> row.get("id") + " " + row.get("name") + " "
                + row.get("p")).sorted().toList();
        assertEquals(out.size(), new HashSet<>(out).size(), "a row is repeated");
        return out;
    }

    /**
     * Each row of the table as its map's text, sorted.
     */
    static List<String> texts(final Location root) {
        return read(root).rows().stream().map(Object::toString).sorted().toList();
    }

    /**
     * The scan the reader plans of the current snapshot.
     */
    static Planner.Scan plan(final Location root) {
        return Planner.plan(STORAGE, root, ok(new IcebergReader(DEFAULTS).metadata(STORAGE, root)), DEFAULTS, null);
    }

    /**
     * The data files the current snapshot's manifests list, as written, column statistics and all: a plan's records
     * hold none.
     */
    static List<Plan.DataFile> written(final Location root) {
        final var manifests = new LinkedHashSet<Location>();
        plan(root).data().forEach(file -> manifests.add(file.manifest()));
        final var out = new ArrayList<Plan.DataFile>();
        for (final var manifest : manifests) {
            try (var entries = Manifests.entries(STORAGE, manifest, AvroOptions.defaults(), 0)) {
                entries.filter(entry -> entry.status() != Plan.DELETED).forEach(entry -> out.add(entry.file()));
            }
        }
        return out;
    }

    /**
     * The table's data files.
     */
    static Set<Location> data(final Location root) {
        final var files = new HashSet<Location>();
        plan(root).data().forEach(file -> files.add(file.path()));
        return files;
    }

    /**
     * The current metadata of the local table at {@code path}.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> metadata(final Path path) {
        try {
            return (Map<String, Object>) ok(JSON.parse(Files.readString(Tables.latest(path)), true));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The last snapshot's summary.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> summary(final Path path) {
        return (Map<String, Object>) snapshots(path).getLast().get("summary");
    }

    /**
     * The snapshots of the local table at {@code path}.
     */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> snapshots(final Path path) {
        return (List<Map<String, Object>>) metadata(path).get("snapshots");
    }

    /**
     * The current snapshot's manifest-list records.
     */
    @SuppressWarnings("unchecked")
    private static List<Manifest> manifests(final Path path) {
        final var metadata = metadata(path);
        final var snapshot = ((List<Map<String, Object>>) metadata.get("snapshots")).stream()
                .filter(found -> found.get("snapshot-id").equals(metadata.get("current-snapshot-id"))).findFirst()
                .orElseThrow();
        try (var records = Manifests.list(STORAGE, file((String) snapshot.get("manifest-list")), AVRO)) {
            return records.toList();
        }
    }

    /**
     * The entries of the manifest recorded as {@code recorded}.
     */
    private static List<Entry> entries(final String recorded) {
        try (var entries = Manifests.entries(STORAGE, file(recorded), AVRO, 0)) {
            return entries.toList();
        }
    }

    private static Location file(final String recorded) {
        return Location.file(URI.create(recorded).getPath());
    }

    /**
     * The files under the table's {@code data/}, by name.
     */
    static Set<String> files(final Path path) {
        try (Stream<Path> files = Files.list(path.resolve("data"))) {
            final var names = new HashSet<String>();
            files.forEach(file -> names.add(file.getFileName().toString()));
            return names;
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * A backend over the filesystem one that runs {@code race} before each of the first {@code races} commits.
     */
    private static IcebergBackend racing(final AtomicInteger calls, final int races, final Runnable race) {
        final var inner = IcebergBackend.filesystem();
        return new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                    final Location root, final boolean oversized) {
                return inner.current(storage, root, oversized);
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location root,
                    final IcebergBackend.Build build, final boolean oversized) {
                if (calls.getAndIncrement() < races) {
                    race.run();
                }
                return inner.commit(storage, root, build, oversized);
            }
        };
    }

    /**
     * The {@code avro.schema} text in the header of the Avro file {@code bytes}.
     */
    private static String schema(final byte[] bytes) {
        final var key = "avro.schema";
        var index = new String(bytes, StandardCharsets.ISO_8859_1).indexOf(key) + key.length();
        var value = 0L;
        var shift = 0;
        while (true) {
            final var next = bytes[index++];
            value |= (long) (next & 0x7f) << shift;
            if ((next & 0x80) == 0) {
                break;
            }
            shift += 7;
        }
        return new String(bytes, index, (int) (value >> 1), StandardCharsets.UTF_8);
    }

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    @Test
    void testAnUnknownStrategyIsUnsupported() {
        write(root, rows(0, 1));
        Tables.properties(path, Map.of("write.delete.mode", "merge-on-write"));
        failsWith(mutations(root).delete(ids(id -> true), null), Kind.UNSUPPORTED,
                "Iceberg write.delete.mode is merge-on-write; copy-on-write and merge-on-read are supported");
        assertEquals(List.of(0L, 1L), live(root));
    }

    @Test
    void testAWhereOfTheWrongArityIsInvalidAndRemovesTheStagedFiles() {
        write(root, rows(0, 1, 2));
        write(root, rows(10, 11, 12));
        final var before = files(path);
        final var snapshots = snapshots(path).size();
        // The first file read is rewritten before the second one's Where answers wrongly.
        final var first = new boolean[]{true};
        failsWith(mutations(root).delete(chunk -> {
            final var answers = ids(id -> id % 2 == 0).apply(chunk);
            if (first[0]) {
                first[0] = false;
                return answers;
            }
            return BoolColumn.of("where", List.of(true));
        }, null), Kind.INVALID, "A Where gave 1 answers for 3 rows");
        assertEquals(before, files(path));
        assertEquals(snapshots, snapshots(path).size());
        assertEquals(List.of(0L, 1L, 2L, 10L, 11L, 12L), live(root));
    }

    /**
     * An error in a caller-supplied predicate is an Err, over Iceberg. A Where that
     * throws, after the first file's rows are rewritten, is an Err of kind INVALID carrying the exception, the staged
     * files removed and nothing committed.
     */
    @Test
    void testAWhereThatThrowsIsAnErrAndRemovesTheStagedFiles() {
        write(root, rows(0, 1, 2));
        write(root, rows(10, 11, 12));
        final var before = files(path);
        final var snapshots = snapshots(path).size();
        final var first = new boolean[]{true};
        final var error = failsWith(mutations(root).delete(chunk -> {
            if (first[0]) {
                first[0] = false;
                return ids(id -> id % 2 == 0).apply(chunk);
            }
            throw new IllegalStateException("predicate bug");
        }, null), Kind.INVALID, "predicate bug");
        assertInstanceOf(IllegalStateException.class, error.cause());
        assertEquals(before, files(path));
        assertEquals(snapshots, snapshots(path).size());
        assertEquals(List.of(0L, 1L, 2L, 10L, 11L, 12L), live(root));
    }

    @Test
    void testAStatementRunsAgainFromTheNewHeadWhenAnotherCommitLandsFirst() {
        write(root, rows(0, 1, 2));
        final var calls = new AtomicInteger();
        final var asked = new ArrayList<Long>();
        final var backend = racing(calls, 1, () -> write(root, rows(4)));
        final var mutations = new IcebergMutations(STORAGE, root, DEFAULTS.toBuilder().backend(backend).build());
        final var version = ok(mutations.delete(chunk -> {
            chunk.column("id").value().orElseThrow().values().forEach(id -> asked.add((Long) id));
            return ids(id -> id % 2 == 0).apply(chunk);
        }, null));
        assertEquals(2, calls.get());
        // The first commit asked of the row the race appended, which matched, so the head it moved is a conflict
        // (serializable isolation); the second run read it again.
        assertEquals(List.of(0L, 0L, 1L, 1L, 2L, 2L, 4L, 4L), asked.stream().sorted().toList());
        assertEquals(List.of(1L), live(root));
        assertEquals(Tables.version(Tables.latest(path).getFileName().toString()), version.getAsLong());
        // The first run's files were removed: only the live data file and the race's remain.
        assertEquals(1, data(root).size());
    }

    @Test
    void testAStatementThatLosesEveryRunIsAConflict() {
        write(root, rows(0, 1, 2));
        final var calls = new AtomicInteger();
        // Each race appends a row the statement matches, so no run may commit on the moved head (a row it
        // did not match would let it land).
        final var backend = racing(calls, Integer.MAX_VALUE, () -> write(root, rows(1)));
        final var mutations = new IcebergMutations(STORAGE, root, DEFAULTS.toBuilder().backend(backend).build());
        failsWith(mutations.delete(ids(id -> id == 1), null), Kind.CONFLICT,
                "Iceberg table " + root + " changed while it was being modified; retry");
        assertEquals(Backoff.ATTEMPTS, calls.get());
        assertTrue(live(root).contains(1L));
    }

    @Test
    void testARunThatReadsAnotherSchemaThanTheBoundOneIsAConflict() {
        write(root, rows(0, 1, 2));
        final var mutations = mutations(root);
        ok(mutations.schema());
        ok(new IcebergWriter(DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build()).write(STORAGE, root,
                table(List.of(Field.of("id", DataType.INT64, false)), List.of(List.of(0L, 1L, 2L)))));
        failsWith(mutations.delete(ids(id -> id == 1), null), Kind.CONFLICT, "Iceberg table " + root + ": its schema "
                + "changed while the statement ran; run the statement again to bind it to the new schema");
        assertEquals(List.of(0L, 1L, 2L), live(root));
    }

    @Test
    void testExistsSchemaAndInsert() {
        final var mutations = mutations(root);
        assertEquals("Iceberg", mutations.format());
        assertFalse(ok(mutations.exists()));
        failsWith(mutations.schema(), Kind.MISSING, "Not an Iceberg table (no current metadata): " + root);
        failsWith(mutations.delete(ids(id -> true), null), Kind.MISSING);
        write(root, rows(0, 1, 2), "p");
        assertTrue(ok(mutations(root).exists()));
        assertEquals(List.of("id", "name", "p"), ok(mutations(root).schema()).names());
        assertTrue(ok(mutations(root).insert(rows(3))).isPresent());
        assertEquals(List.of(0L, 1L, 2L, 3L), live(root));
        // An insert writes under the table's spec.
        assertEquals(4, data(root).size());
        failsWith(new IcebergMutations(STORAGE, root, DEFAULTS.toBuilder().ceiling(-1).build()).delete(
                ids(id -> true), null), Kind.INVALID);
    }

    @Test
    void testARewriteOfAUUIDBucketedTablePlacesRowsByTheirSixteenBytes() {
        final var uuids = Stream.generate(() -> UUID.randomUUID().toString()).limit(16).toList();
        write(root, table(List.of(Field.of("id", DataType.INT64, false), Field.of("u", DataType.STRING, false)),
                List.of(LongStream.range(0, uuids.size()).boxed().toList(), uuids)));
        // As another engine declares it: a uuid column, bucketed.
        Tables.patch(path, metadata -> {
            @SuppressWarnings("unchecked")
            final var schemas = (List<Map<String, Object>>) metadata.get("schemas");
            @SuppressWarnings("unchecked")
            final var fields = (List<Map<String, Object>>) schemas.getFirst().get("fields");
            fields.get(1).put("type", "uuid");
        });
        Tables.respec(path, List.of(List.of("u", "bucket[4]", "u_bucket")));
        // Copy-on-write rewrites the other rows under the bucketed spec.
        ok(mutations(root).delete(ids(id -> id == 0), null));
        final var bucket = Transform.parse("bucket[4]").orElseThrow();
        final var scan = plan(root);
        var moved = 0;
        var differs = false;
        for (final var file : scan.data()) {
            assertEquals(1, file.spec());
            final var value = file.entry().file().partition().get("u_bucket");
            assertNotNull(value);
            // Iceberg's Files, beside java.nio.file.Files.
            try (var live = com.libdbm.bigdata.format.iceberg.internal.Files.live(STORAGE, scan, Deletes.NONE, file,
                    null, null, DEFAULTS.parquet(), 100)) {
                for (final var batch : live.toList()) {
                    for (final var uuid : batch.rows().column("u").value().orElseThrow().values()) {
                        assertEquals(bucket.apply(Conversions.bytes((UUID) uuid), DataType.BINARY), value);
                        differs |= !value.equals(bucket.apply(uuid.toString(), DataType.STRING));
                        moved++;
                    }
                }
            }
        }
        assertEquals(uuids.size() - 1, moved);
        assertTrue(differs, "every row's text hashes to the bucket of its bytes; pick other uuids");
    }

    /**
     * A rewritten manifest keeps each entry its snapshot id: entries that inherit
     * their snapshot id from the manifest list, as Spark writes them, keep it through a copy-on-write rewrite.
     */
    @Test
    void testARewrittenManifestKeepsEachEntryItsSnapshotId() throws IOException {
        final var ids = List.of(1L, 2L, 3L);
        write(root, table(List.of(Field.of("id", DataType.INT64), Field.of("p", DataType.STRING)), List.of(ids,
                ids.stream().map(id -> id < 3 ? "a" : "b").toList())), "p");
        final var added = snapshots(path).getLast().get("snapshot-id");
        final var manifest = file(manifests(path).getFirst().path());
        final var bytes = Files.readAllBytes(Path.of(manifest.path()));
        final var records = ok(new AvroReader(AVRO).read(STORAGE, manifest));
        assertEquals(2, records.size());
        final var cleared = new ArrayList<Map<String, Object>>();
        for (final var record : records) {
            final var copy = new LinkedHashMap<>(record);
            copy.put("snapshot_id", null);
            cleared.add(copy);
        }
        Files.delete(Path.of(manifest.path()));
        ok(new AvroWriter(AVRO).write(STORAGE, manifest, schema(bytes), cleared));
        // Copy-on-write rewrites that manifest: the file of p = 'b' goes, the other stays, added by the first
        // snapshot.
        Tables.properties(path, Map.of("write.delete.mode", "copy-on-write"));
        ok(mutations(root).delete(ids(id -> id == 3), null));
        final var deleting = snapshots(path).getLast().get("snapshot-id");
        final var kept = new ArrayList<List<Object>>();
        for (final var listed : manifests(path)) {
            for (final var entry : entries(listed.path())) {
                kept.add(Arrays.asList(entry.status(), entry.snapshot()));
            }
        }
        // EXISTING keeps the snapshot that added it, DELETED names the delete.
        assertTrue(kept.containsAll(List.of(List.of(0, added), List.of(2, deleting))), kept::toString);
        assertTrue(kept.stream().noneMatch(entry -> entry.get(1) == null), kept::toString);
        assertEquals(List.of(1L, 2L), live(root));
    }

    @Nested
    class MergeOnRead {

        private void prepare(final long[] values, final String... partitions) {
            write(root, rows(values), partitions);
            Tables.properties(path, Map.of("write.delete.mode", "merge-on-read"));
        }

        @Test
        void testWritesPositionDeletesAndRewritesNoDataFile() {
            prepare(range(10));
            final var before = data(root);
            final var version = ok(mutations(root).delete(ids(id -> id % 2 == 1), null));
            assertTrue(version.getAsLong() > 0);
            assertEquals(List.of(0L, 2L, 4L, 6L, 8L), live(root));
            assertEquals(before, data(root));
            final var scan = plan(root);
            assertEquals(1, scan.positions().size());
            final var entry = scan.positions().getFirst().entry().file();
            assertEquals(Plan.POSITION, entry.content());
            assertEquals(5, entry.records());
            assertEquals("delete", summary(path).get("operation"));
            assertEquals("5", summary(path).get("added-position-deletes"));
            // Its data files' rows overstate the live ones, which a position delete may overlap: no totals.
            assertFalse(summary(path).containsKey("total-records"), summary(path).toString());
            // The delete's sequence number is the snapshot's, above the data's.
            assertTrue(scan.positions().getFirst().sequence() > scan.data().getFirst().sequence());
        }

        @Test
        void testAWhereSeesEachLiveRowOnceNeverADeletedOne() {
            prepare(range(10));
            ok(mutations(root).delete(ids(id -> id < 4), null));
            final var seen = new ArrayList<Long>();
            ok(mutations(root).delete(chunk -> {
                chunk.column("id").value().orElseThrow().values().forEach(id -> seen.add((Long) id));
                return ids(id -> id == 9).apply(chunk);
            }, null));
            assertEquals(List.of(4L, 5L, 6L, 7L, 8L, 9L), seen.stream().sorted().toList());
            assertEquals(List.of(4L, 5L, 6L, 7L, 8L), live(root));
        }

        @Test
        void testNullAndFalseDoNotMatchAndNothingMatchedCommitsNothing() {
            prepare(new long[]{0, 1, 2});
            final var versions = snapshots(path).size();
            assertEquals(OptionalLong.empty(), ok(mutations(root).delete(ids(id -> null), null)));
            assertEquals(OptionalLong.empty(), ok(mutations(root).delete(ids(id -> false), null)));
            assertEquals(versions, snapshots(path).size());
            assertEquals(List.of(0L, 1L, 2L), live(root));
        }

        @Test
        void testEachDeleteFileTakesItsDataFilePartition() {
            prepare(range(9), "p");
            ok(mutations(root).delete(ids(id -> id < 5), null));
            assertEquals(List.of(5L, 6L, 7L, 8L), live(root));
            final var scan = plan(root);
            assertEquals(3, scan.positions().size());
            for (final var delete : scan.positions()) {
                final var file = delete.entry().file();
                final var target = scan.data().stream().filter(data -> data.entry().file().path()
                        .equals(file.referenced())).findFirst().orElseThrow();
                assertEquals(target.entry().file().partition(), file.partition());
                assertEquals(target.spec(), delete.spec());
            }
        }
    }

    @Nested
    class CopyOnWrite {

        @Test
        void testGivesTheRowsMergeOnReadGives() {
            final var read = new LinkedHashMap<String, List<String>>();
            for (final var mode : List.of("merge-on-read", "copy-on-write")) {
                final var at = path.resolveSibling(mode);
                final var location = Location.file(at.toString());
                write(location, rows(range(12)), "p");
                Tables.properties(at, Map.of("write.delete.mode", mode));
                ok(mutations(location).delete(ids(id -> id % 4 == 1), null));
                read.put(mode, texts(location));
            }
            assertEquals(read.get("merge-on-read"), read.get("copy-on-write"));
            assertTrue(plan(Location.file(path.resolveSibling("copy-on-write").toString())).positions().isEmpty());
            // The rewrite leaves no delete file, so its totals are the live rows; merge-on-read's, and an append's
            // over it, carrying its delete manifest forward, give none.
            assertEquals("9", summary(path.resolveSibling("copy-on-write")).get("total-records"));
            assertFalse(summary(path.resolveSibling("merge-on-read")).containsKey("total-records"));
            final var appended = Location.file(path.resolveSibling("merge-on-read").toString());
            write(appended, rows(range(1)), "p");
            assertFalse(summary(path.resolveSibling("merge-on-read")).containsKey("total-records"));
        }

        @Test
        void testRewritesOnlyTheAffectedFileMarkingItDeleted() {
            write(root, rows(range(9)), "p");
            write(root, rows(20, 21));
            final var before = data(root);
            final var listed = manifests(path);
            ok(mutations(root).delete(ids(id -> id == 4), null));
            assertEquals(List.of(0L, 1L, 2L, 3L, 5L, 6L, 7L, 8L, 20L, 21L), live(root));
            final var after = data(root);
            // The p=1 file (1, 4, 7) is replaced; every other file is kept.
            final var gone = new HashSet<>(before);
            gone.removeAll(after);
            final var added = new HashSet<>(after);
            added.removeAll(before);
            assertEquals(1, gone.size());
            assertEquals(1, added.size());
            final var now = manifests(path);
            // The manifest of the second append lists no removed file: unchanged.
            final var untouched = listed.stream().filter(record -> Long.valueOf(2).equals(record.rows()))
                    .findFirst().orElseThrow();
            assertEquals(1, now.stream().filter(record -> record.path().equals(untouched.path())).count());
            // The partitioned manifest is rewritten: one DELETED, two EXISTING.
            final var rewritten = now.stream().filter(record -> Integer.valueOf(1).equals(record.deleted())
                    && Integer.valueOf(2).equals(record.existing())).findFirst().orElseThrow();
            final var entries = entries(rewritten.path());
            assertEquals(List.of(0, 0, 2), entries.stream().map(Entry::status).sorted().toList());
            // Explicit in the file itself: an entry left to inherit would read as the manifest's (0 here).
            for (final var entry : entries) {
                assertNotEquals(0L, entry.sequence());
            }
            assertEquals("overwrite", summary(path).get("operation"));
            assertEquals("1", summary(path).get("deleted-data-files"));
            assertEquals("2", summary(path).get("added-records"));
        }

        @Test
        void testAFileWhoseRowsAllGoIsRemovedWithNoReplacement() {
            write(root, rows(0, 1));
            write(root, rows(5, 6));
            ok(mutations(root).delete(ids(id -> id >= 5), null));
            assertEquals(List.of(0L, 1L), live(root));
            assertEquals(1, data(root).size());
        }

        @Test
        void testKeepsPositionDeletesThatStillApplyAndDropsThoseOfARemovedFile() {
            write(root, rows(0, 1, 2));
            write(root, rows(10, 11, 12));
            Tables.properties(path, Map.of("write.delete.mode", "merge-on-read"));
            ok(mutations(root).delete(ids(id -> id == 1 || id == 11), null));
            assertEquals(2, plan(root).positions().size());
            Tables.properties(path, Map.of("write.delete.mode", "copy-on-write"));
            // Rewrite the 0-2 file: its delete goes, the 10-12 file's stays.
            ok(mutations(root).delete(ids(id -> id == 2), null));
            final var scan = plan(root);
            assertEquals(1, scan.positions().size());
            final var kept = scan.data().stream().filter(file -> file.entry().file().records() == 3).findFirst()
                    .orElseThrow();
            assertEquals(kept.entry().file().path(), scan.positions().getFirst().entry().file().referenced());
            assertEquals("1", summary(path).get("removed-delete-files"));
            // Rows deleted before stay deleted.
            assertEquals(List.of(0L, 10L, 12L), live(root));
        }
    }

    @Nested
    class CopyOnWriteOverAFileOfSeveralBatches {

        @Test
        void testDeleteDecidesEachRowOnce() {
            // 25,000 rows in one file, which reads as three batches; every 1,000th row matches.
            final var values = range(25_000);
            write(root, rows(values));
            final var decided = new AtomicInteger();
            ok(mutations(root).delete(chunk -> {
                decided.addAndGet(chunk.size());
                return ids(id -> id % 1000 == 0).apply(chunk);
            }, null));
            assertEquals(values.length, decided.get());
            assertEquals(LongStream.of(values).filter(id -> id % 1000 != 0).boxed().toList(), live(root));
        }
    }
}
