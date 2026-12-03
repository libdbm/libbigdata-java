package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Paths;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergWriter#vacuum}, the removal of orphan files, as delta's {@code VacuumTests}: an orphan data file, an
 * orphan manifest and manifest list, a file inside the retention kept, a file outside {@code data/} and
 * {@code metadata/} kept, every referenced file kept (this writer's tables after appends, an overwrite and position
 * deletes, a metadata file the log does not name deleted; the pyiceberg and Spark fixtures, whose hidden checksum files
 * are kept too), an expired snapshot's files left behind by a failed {@code expire}, a statistics file and a version 1
 * snapshot's inline manifests kept, a missing manifest deleting nothing, and a missing table.
 */
@Timeout(60)
class VacuumTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final Instant OLD = Instant.now().minus(Duration.ofDays(30));

    private Path directory;
    private Path path;
    private Location root;

    private static IcebergWriter writer() {
        return new IcebergWriter(DEFAULTS);
    }

    /**
     * Every file under {@code table}, relative to it.
     */
    private static Set<String> files(final Path table) {
        try (Stream<Path> paths = Files.walk(table)) {
            final var out = new TreeSet<String>();
            paths.filter(Files::isRegularFile).forEach(file -> out.add(table.relativize(file).toString()));
            return out;
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Makes every file under {@code table} a month old, so only references keep it.
     */
    private static void age(final Path table) {
        try (Stream<Path> paths = Files.walk(table)) {
            for (final var file : paths.filter(Files::isRegularFile).toList()) {
                Files.setLastModifiedTime(file, FileTime.from(OLD));
            }
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @BeforeEach
    void setup(@TempDir final Path temporary) {
        directory = temporary;
        path = temporary.resolve("t");
        root = Location.file(path.toString());
    }

    /**
     * Writes an old file {@code name} under the table.
     */
    private Location orphan(final String name) throws IOException {
        final var file = path.resolve(name);
        Files.writeString(file, "orphan");
        Files.setLastModifiedTime(file, FileTime.from(OLD));
        return Location.file(file.toString());
    }

    private Set<Long> live(final Location at) {
        final var out = new TreeSet<Long>();
        ok(new IcebergReader(DEFAULTS).read(STORAGE, at, ScanOptions.defaults())).rows()
                .forEach(row -> out.add((Long) row.get("id")));
        return out;
    }

    @Test
    void testAnOrphanDataFileIsDeleted() throws IOException {
        ok(writer().write(STORAGE, root, rows(0, 1, 2)));
        age(path);
        final var orphan = orphan("data/00000-0-orphan.parquet");
        assertEquals(List.of(orphan), writer().vacuum(STORAGE, root, null));
        assertFalse(Files.exists(path.resolve("data/00000-0-orphan.parquet")));
        assertEquals(Set.of(0L, 1L, 2L), live(root));
    }

    @Test
    void testAnOrphanManifestAndManifestListAreDeleted() throws IOException {
        ok(writer().write(STORAGE, root, rows(0, 1, 2)));
        age(path);
        final var manifest = orphan("metadata/orphan-m0.avro");
        final var list = orphan("metadata/snap-1-0-orphan.avro");
        assertEquals(Set.of(manifest, list), Set.copyOf(writer().vacuum(STORAGE, root, null)));
        assertEquals(Set.of(0L, 1L, 2L), live(root));
    }

    @Test
    void testAFileInsideTheRetentionIsKept() throws IOException {
        ok(writer().write(STORAGE, root, rows(0, 1, 2)));
        Files.writeString(path.resolve("data/00000-0-fresh.parquet"), "fresh");
        // The default retention is 7 days.
        assertEquals(List.of(), writer().vacuum(STORAGE, root, null));
        assertTrue(Files.exists(path.resolve("data/00000-0-fresh.parquet")));
        assertEquals(List.of(), writer().vacuum(STORAGE, root, Duration.ofHours(1)));
    }

    @Test
    void testAFileOutsideDataAndMetadataIsKept() throws IOException {
        ok(writer().write(STORAGE, root, rows(0, 1, 2)));
        age(path);
        orphan("notes.txt");
        assertEquals(List.of(), writer().vacuum(STORAGE, root, null));
        assertTrue(Files.exists(path.resolve("notes.txt")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"copy-on-write", "merge-on-read"})
    void testEveryReferencedFileIsKept(final String mode) {
        final var writer = new IcebergWriter(DEFAULTS.toBuilder().partitions(List.of("p")).build());
        ok(writer.write(STORAGE, root, rows(0, 1, 2, 3)));
        ok(writer().write(STORAGE, root, rows(4, 5)));
        // The test's property edit republishes the metadata without logging the file it replaced, which no live
        // metadata then names: the one file the vacuum deletes.
        final var unlogged = Location.file(Tables.latest(path).toString());
        Tables.properties(path, Map.of("write.delete.mode", mode));
        ok(new IcebergMutations(STORAGE, root, DEFAULTS).delete(ids(id -> id == 1 || id == 4), null));
        ok(new IcebergWriter(DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build()).write(STORAGE, root,
                rows(6, 7)));
        ok(writer().write(STORAGE, root, rows(8)));
        age(path);
        final var before = files(path);
        assertTrue(before.contains("metadata/version-hint.text"), before.toString());
        assertEquals(List.of(unlogged), writer().vacuum(STORAGE, root, Duration.ZERO));
        final var kept = new TreeSet<>(before);
        kept.remove(path.relativize(Path.of(unlogged.path())).toString());
        assertEquals(kept, files(path));
        // Time travel to the first snapshot still reads.
        final var first = (Long) DeleteTests.snapshots(path).getFirst().get("snapshot-id");
        final var read = ok(new IcebergReader(DEFAULTS.toBuilder().snapshot(first).build()).read(STORAGE, root,
                ScanOptions.defaults()));
        assertEquals(4, read.size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"pyiceberg_written", "spark_deletes"})
    void testAnotherWritersReferencedFilesAreKept(final String fixture) throws URISyntaxException {
        final var base = Path.of(Objects.requireNonNull(VacuumTests.class.getResource("README.md")).toURI())
                .getParent();
        final var copy = directory.resolve(fixture);
        Tables.clone(base.resolve(fixture), copy);
        age(copy);
        final var before = files(copy);
        final var at = Location.file(copy.toString());
        final var rows = ok(new IcebergReader(DEFAULTS).read(STORAGE, at, ScanOptions.defaults())).size();
        // The relocated tables name their files at the paths they were written at, re-rooted as the reader does;
        // the Spark table's hidden checksum files are kept.
        assertEquals(List.of(), writer().vacuum(STORAGE, at, Duration.ZERO));
        assertEquals(before, files(copy));
        assertEquals(rows, ok(new IcebergReader(DEFAULTS).read(STORAGE, at, ScanOptions.defaults())).size());
    }

    @Test
    void testAnExpiredSnapshotsFilesLeftByAFailedExpiryAreDeleted() throws InterruptedException {
        final var refuse = new AtomicBoolean(true);
        final Fault fault = (operation, location) -> refuse.get() && operation == Fault.Operation.DELETE
                ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "refused"), false)) : Optional.empty();
        final var memory = new MemoryStorage(fault);
        final var at = Location.parse("mem://lake/t").value();
        ok(writer().write(memory, at, rows(1)));
        ok(new IcebergWriter(DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build()).write(memory, at,
                rows(2)));
        // The expiry commits but cannot delete the first snapshot's files: its manifest list, manifest and data file.
        failsWith(writer().expire(memory, at, 1, null), Kind.IO);
        refuse.set(false);
        Thread.sleep(5);
        final var deleted = writer().vacuum(memory, at, Duration.ZERO);
        assertEquals(3, deleted.size(), deleted.toString());
        assertEquals(1, deleted.stream().filter(file -> file.toString().contains("/data/")).count());
        assertEquals(List.of(2L), ok(new IcebergReader(DEFAULTS).read(memory, at, ScanOptions.defaults())).rows()
                .stream().map(row -> row.get("id")).toList());
        // The metadata files the log names are kept: nothing is left to delete.
        assertEquals(List.of(), writer().vacuum(memory, at, Duration.ZERO));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testAStatisticsFileAndAVersion1SnapshotsInlineManifestsAreKept() throws IOException {
        ok(writer().write(STORAGE, root, rows(0, 1)));
        final var statistics = orphan("metadata/statistics.stats");
        final var list = (String) DeleteTests.snapshots(path).getLast().get("manifest-list");
        final List<String> named;
        try (var records = Manifests.list(STORAGE, Location.file(URI.create(list).getPath()), AvroOptions.defaults())) {
            named = records.map(record -> record.path()).toList();
        }
        // The metadata lists a statistics file, and the snapshot lists its manifests inline, as version 1 may.
        Tables.patch(path, json -> {
            json.put("statistics", List.of(Map.of("snapshot-id", json.get("current-snapshot-id"), "statistics-path",
                    Paths.reference(statistics), "file-size-in-bytes", 6L, "file-footer-size-in-bytes", 0L,
                    "blob-metadata", List.of())));
            final var snapshots = new ArrayList<>((List<Map<String, Object>>) json.get("snapshots"));
            final var last = new LinkedHashMap<>(snapshots.getLast());
            last.remove("manifest-list");
            last.put("manifests", named);
            snapshots.set(snapshots.size() - 1, last);
            json.put("snapshots", snapshots);
        });
        age(path);
        // Only the manifest list, which nothing names any more, goes.
        assertEquals(List.of(Location.file(URI.create(list).getPath())), writer().vacuum(STORAGE, root,
                Duration.ZERO));
        assertTrue(Files.exists(Path.of(statistics.path())));
        assertEquals(Set.of(0L, 1L), live(root));
    }

    /**
     * A commit keeps the {@code statistics} it does not write, so a vacuum after it keeps them.
     */
    @Test
    void testAStatisticsFileSurvivesACommit() throws IOException {
        ok(writer().write(STORAGE, root, rows(0)));
        final var statistics = orphan("metadata/statistics.stats");
        Tables.patch(path, json -> json.put("statistics", List.of(Map.of("snapshot-id", json.get("current-snapshot-id"),
                "statistics-path", Paths.reference(statistics), "file-size-in-bytes", 6L, "file-footer-size-in-bytes",
                0L, "blob-metadata", List.of()))));
        ok(writer().write(STORAGE, root, rows(1)));
        age(path);
        writer().vacuum(STORAGE, root, Duration.ZERO);
        assertTrue(Files.exists(Path.of(statistics.path())));
        assertEquals(Set.of(0L, 1L), live(root));
    }

    @Test
    void testAMissingManifestDeletesNothing() throws IOException {
        ok(writer().write(STORAGE, root, rows(0)));
        ok(writer().write(STORAGE, root, rows(1)));
        age(path);
        orphan("data/00000-0-orphan.parquet");
        try (Stream<Path> files = Files.list(path.resolve("metadata"))) {
            Files.delete(files.filter(file -> file.getFileName().toString().endsWith("-m0.avro")).findFirst()
                    .orElseThrow());
        }
        assertEquals(List.of(), writer().vacuum(STORAGE, root, Duration.ZERO));
        assertTrue(Files.exists(path.resolve("data/00000-0-orphan.parquet")));
    }

    @Test
    void testAMissingTableDeletesNothing() throws IOException {
        Files.createDirectories(path.resolve("data"));
        orphan("data/00000-0-orphan.parquet");
        assertEquals(List.of(), writer().vacuum(STORAGE, root, Duration.ZERO));
        assertTrue(Files.exists(path.resolve("data/00000-0-orphan.parquet")));
        assertEquals(List.of(), writer().vacuum(STORAGE, Location.file(directory.resolve("absent").toString()),
                null));
    }
}
