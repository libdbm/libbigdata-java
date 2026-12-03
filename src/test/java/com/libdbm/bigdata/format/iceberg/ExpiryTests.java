package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergWriter#expire}: the snapshots it keeps, the files it deletes, and its acceptance of the recovery
 * override. A {@code retain} below 1 is INVALID. Also: a table vanishing during the expiry, files that cannot be
 * deleted, the survivors re-derived after a concurrent commit, {@code last-updated-ms} updated, and a version 1
 * snapshot's inline manifests counted as reached.
 */
@Timeout(120)
class ExpiryTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final AvroOptions AVRO = AvroOptions.defaults();

    private Path directory;
    private Path path;
    private Location root;

    /**
     * One required INT64 column {@code id}.
     */
    private static Table rows(final long... ids) {
        return table(List.of(Field.of("id", DataType.INT64, false)), List.of(LongStream.of(ids).boxed().toList()));
    }

    private static IcebergWriter writer() {
        return new IcebergWriter(DEFAULTS);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> snapshots(final Map<String, Object> metadata) {
        return (List<Map<String, Object>>) metadata.get("snapshots");
    }

    private static Set<Long> ids(final Location at, final Long snapshot) {
        final var read = ok(new IcebergReader(DEFAULTS.toBuilder().snapshot(snapshot).build()).read(STORAGE, at,
                ScanOptions.defaults()));
        final var ids = new HashSet<Long>();
        read.rows().forEach(row -> ids.add((Long) row.get("id")));
        return ids;
    }

    /**
     * A {@code file:} URI's path.
     */
    private static Path strip(final String uri) {
        return Path.of(uri.startsWith("file:") ? URI.create(uri).getPath() : uri);
    }

    /**
     * The manifest paths of the manifest list at {@code list}, as recorded.
     */
    private static List<String> manifests(final Path list) {
        try (var records = Manifests.list(STORAGE, Location.file(list.toString()), AVRO)) {
            return records.map(record -> record.path()).toList();
        }
    }

    private static List<Entry> entries(final Path manifest) {
        try (var entries = Manifests.entries(STORAGE, Location.file(manifest.toString()), AVRO, 0)) {
            return entries.toList();
        }
    }

    private static Set<String> names(final Path directory, final String suffix) {
        try (Stream<Path> files = Files.list(directory)) {
            final var names = new HashSet<String>();
            files.map(file -> file.getFileName().toString()).filter(name -> name.endsWith(suffix))
                    .forEach(names::add);
            return names;
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @BeforeEach
    void setup(@TempDir final Path temporary) {
        directory = temporary;
        path = temporary.resolve("t").toAbsolutePath();
        root = Location.file(path.toString());
    }

    private void write(final Table rows) {
        ok(writer().write(STORAGE, root, rows));
    }

    /**
     * Four appends, four snapshots, each adding one id.
     */
    private void build() {
        for (var i = 1L; i <= 4; i++) {
            write(rows(i));
        }
    }

    /**
     * The newest metadata file's JSON.
     */
    private Map<String, Object> current() {
        return DeleteTests.metadata(path);
    }

    /**
     * The snapshot ids, in order.
     */
    private List<Long> snapshots() {
        return snapshots(current()).stream().map(snapshot -> (Long) snapshot.get("snapshot-id")).toList();
    }

    /**
     * The ids the table reads, at {@code snapshot} or the current one.
     */
    private Set<Long> ids(final Long snapshot) {
        return ids(root, snapshot);
    }

    @Test
    void testRetainsTheNewestNAndDropsTheRest() {
        build();
        final var before = snapshots();
        assertEquals(4, before.size());
        assertEquals(2, ok(writer().expire(STORAGE, root, 2, null)));
        assertEquals(before.subList(2, 4), snapshots());
        // The table itself is untouched: expiry drops history, not data.
        assertEquals(Set.of(1L, 2L, 3L, 4L), ids(null));
    }

    @Test
    void testTimeTravelStillWorksForARetainedSnapshot() {
        build();
        final var before = snapshots();
        ok(writer().expire(STORAGE, root, 2, null));
        // The third snapshot saw ids 1 to 3 and is retained.
        assertEquals(Set.of(1L, 2L, 3L), ids(before.get(2)));
    }

    @Test
    void testRetainNRanksByTimestampNotArrayPosition() {
        build();
        final var all = new ArrayList<Map<String, Object>>();
        Tables.patch(path, json -> {
            // Distinct times, the array shuffled so the newest snapshot that is not current sits first.
            for (final var snapshot : snapshots(json)) {
                final var stamped = new LinkedHashMap<>(snapshot);
                stamped.put("timestamp-ms", 1000L * (all.size() + 1));
                all.add(stamped);
            }
            json.put("snapshots", List.of(all.get(2), all.getFirst(), all.get(1), all.get(3)));
        });
        // Keep the two newest by time: 3 and 4 (current). By position, 2 and 4 would be kept, expiring 3.
        assertEquals(2, ok(writer().expire(STORAGE, root, 2, null)));
        assertEquals(Set.of(all.get(2).get("snapshot-id"), all.get(3).get("snapshot-id")), new HashSet<>(
                snapshots()));
    }

    @Test
    void testReadingAnExpiredSnapshotSaysSoNamingTheId() {
        build();
        final var before = snapshots();
        ok(writer().expire(STORAGE, root, 2, null));
        final var error = failsWith(new IcebergReader(DEFAULTS.toBuilder().snapshot(before.getFirst()).build())
                .read(STORAGE, root, ScanOptions.defaults()), Kind.MISSING);
        assertTrue(error.message().contains(String.valueOf(before.getFirst())), error.message());
        assertTrue(error.message().contains("expired"), error.message());
    }

    @Test
    void testARetainedSnapshotNeverLosesAFileItReaches() {
        build();
        ok(writer().expire(STORAGE, root, 2, null));
        // An append carries prior manifests forward, so the newest snapshot reaches manifests first written for
        // snapshots now expired.
        for (final var snapshot : snapshots(current())) {
            final var list = strip((String) snapshot.get("manifest-list"));
            assertTrue(Files.exists(list), list.toString());
            for (final var recorded : manifests(list)) {
                final var manifest = strip(recorded);
                assertTrue(Files.exists(manifest), manifest.toString());
                for (final var entry : entries(manifest)) {
                    final var data = strip(entry.file().path());
                    assertTrue(Files.exists(data), data.toString());
                }
            }
        }
    }

    @Test
    void testAnExpiredSnapshotsUnreachableManifestListIsDeleted() {
        build();
        final var doomed = strip((String) snapshots(current()).getFirst().get("manifest-list"));
        assertTrue(Files.exists(doomed));
        ok(writer().expire(STORAGE, root, 2, null));
        assertFalse(Files.exists(doomed));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testTheSnapshotLogIsPrunedToTheRetainedSnapshots() {
        build();
        ok(writer().expire(STORAGE, root, 2, null));
        final var retained = new HashSet<>(snapshots());
        final var log = (List<Map<String, Object>>) current().get("snapshot-log");
        assertFalse(log.isEmpty());
        log.forEach(entry -> assertTrue(retained.contains((Long) entry.get("snapshot-id"))));
    }

    @Test
    void testBeforeProtectsSnapshotsNewerThanTheCutoff() {
        build();
        final var before = snapshots();
        // Nothing predates the epoch, so nothing may expire however small retain is.
        assertEquals(0, ok(writer().expire(STORAGE, root, 1, Instant.EPOCH)));
        assertEquals(before, snapshots());
    }

    @Test
    void testBeforeExpiresOnlyWhatPredatesTheCutoff() {
        build();
        final var before = snapshots();
        assertEquals(3, ok(writer().expire(STORAGE, root, 1, Instant.now().plusSeconds(1))));
        assertEquals(List.of(before.getLast()), snapshots());
        assertEquals(Set.of(1L, 2L, 3L, 4L), ids(null));
    }

    @Test
    void testTheCurrentSnapshotIsNeverExpired() {
        build();
        final var before = snapshots();
        assertEquals(3, ok(writer().expire(STORAGE, root, 1, null)));
        assertEquals(List.of(before.getLast()), snapshots());
        assertEquals(Set.of(1L, 2L, 3L, 4L), ids(null));
    }

    @Test
    void testRetainBelow1IsRejected() {
        build();
        failsWith(writer().expire(STORAGE, root, 0, null), Kind.INVALID,
                "retain must be at least 1 (the current snapshot can never be expired): 0");
    }

    @Test
    void testNothingToExpireIsANoOp() {
        build();
        final var before = snapshots();
        final var files = names(path.resolve("metadata"), ".metadata.json");
        assertEquals(0, ok(writer().expire(STORAGE, root, 10, null)));
        assertEquals(before, snapshots());
        // A genuine no-op publishes no new metadata version.
        assertEquals(files, names(path.resolve("metadata"), ".metadata.json"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testASnapshotATagOrBranchNamesSurvivesWithItsFiles() {
        build();
        final var before = snapshots();
        Tables.patch(path, json -> {
            final var refs = new LinkedHashMap<>((Map<String, Object>) json.get("refs"));
            refs.put("v1", Map.of("snapshot-id", before.getFirst(), "type", "tag"));
            refs.put("dev", Map.of("snapshot-id", before.get(1), "type", "branch"));
            json.put("refs", refs);
        });
        assertEquals(1, ok(writer().expire(STORAGE, root, 1, null)));
        assertEquals(List.of(before.getFirst(), before.get(1), before.get(3)), snapshots());
        assertEquals(Set.of(1L), ids(before.getFirst()));
        assertEquals(Set.of(1L, 2L), ids(before.get(1)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testABranchKeepsMinSnapshotsToKeepOfItsAncestors() {
        build();
        final var before = snapshots();
        Tables.patch(path, json -> {
            final var refs = new LinkedHashMap<>((Map<String, Object>) json.get("refs"));
            refs.put("dev", Map.of("snapshot-id", before.get(2), "type", "branch", "min-snapshots-to-keep", 2L));
            json.put("refs", refs);
        });
        assertEquals(1, ok(writer().expire(STORAGE, root, 1, null)));
        assertEquals(before.subList(1, 4), snapshots());
    }

    @Test
    @SuppressWarnings("unchecked")
    void testMetadataLogKeepsWriteMetadataPreviousVersionsMax() {
        write(rows(0));
        Tables.patch(path, json -> {
            final var properties = new LinkedHashMap<>((Map<String, Object>) json.get("properties"));
            properties.put("write.metadata.previous-versions-max", "2");
            json.put("properties", properties);
        });
        build();
        final var log = (List<Map<String, Object>>) current().get("metadata-log");
        assertEquals(2, log.size());
        // The newest entries are kept.
        final var files = log.stream().map(entry -> (String) entry.get("metadata-file")).toList();
        assertEquals(files.stream().sorted().toList(), files);
        ok(writer().expire(STORAGE, root, 1, null));
        assertEquals(2, ((List<?>) current().get("metadata-log")).size());
    }

    @Test
    void testPublishedMetadataNeverLeaksTheInternalVersionField() {
        build();
        ok(writer().expire(STORAGE, root, 1, null));
        assertFalse(current().containsKey("_version"));
        assertFalse(current().containsKey("_file"));
    }

    @Test
    void testExpiringATableThatDoesNotExistFailsLoud() {
        final var absent = Location.file(directory.resolve("absent").toString());
        failsWith(writer().expire(STORAGE, absent, 1, null), Kind.MISSING,
                "Cannot expire snapshots: no Iceberg table at " + absent);
    }

    @Test
    void testExpiryOnARelocatedTableDeletesTheExpiredDataFiles() throws IOException {
        // Iceberg records absolute URIs, so a moved table still names its old location; an overwrite makes the old
        // data files unreachable once their snapshots expire.
        write(rows(1));
        write(rows(2));
        ok(new IcebergWriter(DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build()).write(STORAGE, root,
                rows(9)));
        final var moved = directory.resolve("moved");
        Files.move(path, moved);
        assertEquals(3, names(moved.resolve("data"), "").size());
        final var at = Location.file(moved.toString());
        assertEquals(2, ok(writer().expire(STORAGE, at, 1, null)));
        // The overwrite's file is the only one a retained snapshot reaches; the other two are gone, not orphaned.
        assertEquals(1, names(moved.resolve("data"), "").size(), "expired data files must be deleted, not orphaned");
        assertEquals(Set.of(9L), ids(at, null));
    }

    @Test
    void testAnAppendAfterAnExpiryStillReadsEveryRow() {
        build();
        ok(writer().expire(STORAGE, root, 1, null));
        write(rows(5));
        assertEquals(Set.of(1L, 2L, 3L, 4L, 5L), ids(null));
    }

    @Test
    void testAMissingManifestAbortsExpiryFailClosed() throws IOException {
        build();
        // A manifest a snapshot reaches, not its list: its files' reachability cannot be proven.
        final var list = strip((String) snapshots(current()).getLast().get("manifest-list"));
        final var manifest = strip(manifests(list).getFirst());
        assertTrue(Files.exists(manifest));
        Files.delete(manifest);
        final var before = snapshots();
        failsWith(writer().expire(STORAGE, root, 2, null), Kind.CORRUPT);
        assertEquals(before, snapshots());
    }

    @Test
    void testWillNotDeleteADataFileOutsideTheTableRoot() throws IOException {
        // An append then an overwrite: once the first snapshot expires, its files are unreachable.
        write(rows(1));
        ok(new IcebergWriter(DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build()).write(STORAGE, root,
                rows(2)));
        final var first = strip(manifests(strip((String) snapshots(current()).getFirst().get("manifest-list")))
                .getFirst());
        // A file outside the table root that a tampered manifest names.
        final var external = directory.resolve("external.keep");
        Files.writeString(external, "secret");
        final var entry = entries(first).getFirst();
        final var file = entry.file();
        final var tampered = new DataFile(file.content(), external.toUri().toString(), file.format(),
                file.partition(), file.records(), file.size(), file.sizes(), file.values(), file.nulls(), file.nans(),
                file.lower(), file.upper(), file.key(), file.splits(), file.equality(), file.order(),
                file.referenced(), file.first(), file.offset(), file.length());
        Manifests.write(STORAGE, Location.file(first.toString()), AVRO, List.of(), false, List.of(new Entry(
                entry.status(), entry.snapshot(), entry.sequence(), entry.files(), tampered)));
        // Expiry refuses to resolve, let alone delete, a file outside the root.
        failsWith(writer().expire(STORAGE, root, 1, null), Kind.DENIED);
        assertTrue(Files.exists(external), "an external file must never be deleted by expiry");
        // External paths opt back in.
        ok(new IcebergWriter(DEFAULTS.toBuilder().external(true).build()).expire(STORAGE, root, 1, null));
        assertFalse(Files.exists(external));
    }

    /**
     * The SQL engine's external paths setting reaches the Iceberg format's scans and mutations: a table whose
     * manifest names a data file outside its root is DENIED to an engine without it, and read and changed by one with
     * it.
     */
    @Test
    void testTheEnginesExternalPathsReachTheTable() throws IOException {
        write(rows(1, 2));
        final var manifest = strip(manifests(strip((String) snapshots(current()).getFirst().get("manifest-list")))
                .getFirst());
        final var entry = entries(manifest).getFirst();
        final var file = entry.file();
        final var external = directory.resolve("elsewhere.parquet");
        Files.move(strip(file.path()), external);
        final var moved = new DataFile(file.content(), external.toUri().toString(), file.format(), file.partition(),
                file.records(), file.size(), file.sizes(), file.values(), file.nulls(), file.nans(), file.lower(),
                file.upper(), file.key(), file.splits(), file.equality(), file.order(), file.referenced(),
                file.first(), file.offset(), file.length());
        Manifests.write(STORAGE, Location.file(manifest.toString()), AVRO, List.of(), false, List.of(new Entry(
                entry.status(), entry.snapshot(), entry.sequence(), entry.files(), moved)));
        final var sql = "SELECT id FROM '" + path + "' ORDER BY id";
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()))) {
            failsWith(engine.execute(sql), Kind.DENIED);
            failsWith(engine.execute("DELETE FROM '" + path + "' WHERE id = 2"), Kind.DENIED);
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
            assertEquals(List.of(1L, 2L), ok(engine.execute(sql)).column("id").value().orElseThrow().values());
            ok(engine.execute("DELETE FROM '" + path + "' WHERE id = 2"));
            assertEquals(List.of(1L), ok(engine.execute(sql)).column("id").value().orElseThrow().values());
        }
    }

    // --- Iceberg refuses to publish unreadable metadata ------------------------------------------------------------

    @Test
    void testExpireSnapshotsAcceptsTheRecoveryOverride() {
        final var options = DEFAULTS.toBuilder().oversized(true).build();
        ok(new IcebergWriter(options).write(STORAGE, root, rows(1)));
        ok(new IcebergWriter(options).write(STORAGE, root, rows(2)));
        assertTrue(ok(new IcebergWriter(options).expire(STORAGE, root, 1, null)) >= 0);
    }

    // --- races, deletion failures and metadata --------------------------------------------------------------------

    @Test
    void testATableThatVanishesDuringTheExpiryIsAConflict() {
        build();
        final var vanishing = new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                    final Location at, final boolean oversized) {
                return IcebergBackend.filesystem().current(storage, at, oversized);
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location at,
                    final IcebergBackend.Build build, final boolean oversized) {
                return build.metadata(Optional.empty(), 1).map(text -> 1L);
            }
        };
        final var before = snapshots();
        failsWith(new IcebergWriter(DEFAULTS.toBuilder().backend(vanishing).build()).expire(STORAGE, root, 1, null),
                Kind.CONFLICT, "Cannot expire snapshots: the Iceberg table at " + root + " disappeared mid-commit");
        assertEquals(before, snapshots());
    }

    @Test
    void testTheSurvivorsAreRederivedAgainstTheVersionTheCommitClaims() {
        build();
        final var inner = IcebergBackend.filesystem();
        final var racing = new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                    final Location at, final boolean oversized) {
                return inner.current(storage, at, oversized);
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location at,
                    final IcebergBackend.Build build, final boolean oversized) {
                // A fifth snapshot lands between the expiry's read and its commit.
                write(rows(5));
                return inner.commit(storage, at, build, oversized);
            }
        };
        final var before = snapshots();
        assertEquals(3, ok(new IcebergWriter(DEFAULTS.toBuilder().backend(racing).build()).expire(STORAGE, root, 2,
                null)));
        final var after = snapshots();
        assertEquals(before.subList(3, 4), after.subList(0, 1));
        assertEquals(2, after.size());
        assertEquals(Set.of(1L, 2L, 3L, 4L, 5L), ids(null));
    }

    @Test
    void testFilesThatCannotBeDeletedAreIOAfterTheExpiryCommitted() {
        final Fault fault = (operation, location) -> operation == Fault.Operation.DELETE
                && location.toString().endsWith(".avro")
                        ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO,
                                "refused"), false))
                        : Optional.empty();
        final var memory = new MemoryStorage(fault);
        final var at = Location.parse("mem://lake/t").value();
        for (var i = 1L; i <= 3; i++) {
            ok(writer().write(memory, at, rows(i)));
        }
        final var error = failsWith(writer().expire(memory, at, 1, null), Kind.IO);
        assertTrue(error.message().startsWith("Expired 2 snapshot(s) on " + at + ", but 2 of their files could not "
                + "be deleted and are now orphaned: mem://lake/t/metadata/snap-"), error.message());
        // The expiry committed.
        final var metadata = ok(new IcebergReader(DEFAULTS).metadata(memory, at));
        assertEquals(1, ((List<?>) metadata.json().get("snapshots")).size());
    }

    /**
     * An expiry places the data files its manifests name without a stat each: a HEAD a file on an object store.
     */
    @Test
    void testAnExpiryStatsNoDataFile() {
        final var counting = new AtomicBoolean();
        final var stats = new AtomicInteger();
        final Fault fault = (operation, location) -> {
            if (counting.get() && operation == Fault.Operation.STAT && location.toString().endsWith(".parquet")) {
                stats.incrementAndGet();
            }
            return Optional.empty();
        };
        final var memory = new MemoryStorage(fault);
        final var at = Location.parse("mem://lake/t").value();
        for (var i = 1L; i <= 4; i++) {
            ok(writer().write(memory, at, rows(i)));
        }
        counting.set(true);
        assertEquals(3, ok(writer().expire(memory, at, 1, null)));
        assertEquals(0, stats.get());
        assertEquals(4, ok(new IcebergReader(DEFAULTS).read(memory, at, ScanOptions.defaults())).size());
    }

    @Test
    void testAnExpiryUpdatesLastUpdatedMs() {
        build();
        final var before = (Long) current().get("last-updated-ms");
        Tables.patch(path, json -> json.put("last-updated-ms", 1L));
        ok(writer().expire(STORAGE, root, 1, null));
        // The Iceberg specification asks each metadata file to update it.
        assertTrue((Long) current().get("last-updated-ms") >= before);
    }

    @Test
    void testAVersion1SnapshotsInlineManifestsAreReached() {
        build();
        // The current snapshot lists its manifests inline, as a version 1 writer may; the expired snapshots' lists
        // name the same manifests, which it still reaches.
        final var list = strip((String) snapshots(current()).getLast().get("manifest-list"));
        final var named = manifests(list);
        Tables.patch(path, json -> {
            final var snapshots = new ArrayList<>(snapshots(json));
            final var last = new LinkedHashMap<>(snapshots.getLast());
            last.remove("manifest-list");
            last.put("manifests", named);
            snapshots.set(snapshots.size() - 1, last);
            json.put("snapshots", snapshots);
        });
        assertEquals(3, ok(writer().expire(STORAGE, root, 1, null)));
        for (final var recorded : named) {
            final var manifest = strip(recorded);
            assertTrue(Files.exists(manifest), manifest.toString());
            entries(manifest).forEach(entry -> assertTrue(Files.exists(strip(entry.file().path()))));
        }
    }
}
