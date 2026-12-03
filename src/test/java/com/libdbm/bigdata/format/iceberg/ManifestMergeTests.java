package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Manifest merging on append: an append past the threshold merging the small manifests, a filter pruning a merged
 * manifest by its summaries, nothing merged without merging enabled, expiry removing the manifests a merge replaced,
 * and position deletes applying after their data is merged. Also: the target size bounds each merged manifest, a lost
 * attempt leaves no merged manifest, and a DELETE racing this writer's own merging append runs again.
 */
@Timeout(120)
class ManifestMergeTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergOptions PARTITIONED = DEFAULTS.toBuilder().partitions(List.of("p")).build();
    private static final AvroReader AVRO = new AvroReader(AvroOptions.defaults());

    private Path path;
    private Location root;

    /**
     * Rows of {@code id} and {@code p = 'p<id % 2>'}.
     */
    private static Table rows(final long... ids) {
        return ok(Table.rows("t", LongStream.of(ids).mapToObj(id -> Map.<String, Object>of("id", id, "p", "p"
                + id % 2)).toList()));
    }

    private static List<Map<String, Object>> load(final String reference) {
        return ok(AVRO.read(STORAGE, Location.file(URI.create(reference).getPath())));
    }

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    private void write(final IcebergOptions options, final long... ids) {
        ok(new IcebergWriter(options).write(STORAGE, root, rows(ids)));
    }

    private List<Long> ids() {
        return ok(new IcebergReader(DEFAULTS).read(STORAGE, root, ScanOptions.defaults())).column("id")
                .value().orElseThrow().values().stream().map(Long.class::cast).sorted().toList();
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> metadata() {
        try {
            return (Map<String, Object>) ok(JSON.parse(Files.readString(Tables.latest(path)), true));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The manifest list records of the current snapshot.
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> manifests() {
        final var metadata = metadata();
        final var current = ((List<Map<String, Object>>) metadata.get("snapshots")).stream()
                .filter(snapshot -> snapshot.get("snapshot-id").equals(metadata.get("current-snapshot-id")))
                .findFirst().orElseThrow();
        return load((String) current.get("manifest-list"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void testAnAppendPastTheThresholdMergesTheSmallManifests() {
        write(DEFAULTS, 0);
        Tables.properties(path, Map.of("commit.manifest.min-count-to-merge", "3"));
        for (var id = 1; id < 6; id++) {
            write(DEFAULTS, id);
        }
        final var list = manifests();
        // Each append that carried three or more small manifests merged them: never more than three are listed.
        assertTrue(list.size() <= 3, list.toString());
        final var merged = list.stream().filter(record -> ((Number) record.get("existing_files_count")).longValue() > 0)
                .toList();
        assertFalse(merged.isEmpty());
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L), ids());
        // Each merged entry keeps the snapshot and sequence number it was added under.
        final var snapshots = ((List<Map<String, Object>>) metadata().get("snapshots")).stream()
                .map(snapshot -> snapshot.get("snapshot-id")).collect(Collectors.toSet());
        for (final var record : merged) {
            for (final var entry : load((String) record.get("manifest_path"))) {
                assertEquals(0, entry.get("status"));
                assertTrue(snapshots.contains(entry.get("snapshot_id")), entry.toString());
                assertNotNull(entry.get("sequence_number"));
                assertNotNull(entry.get("file_sequence_number"));
            }
        }
    }

    @Test
    void testAFilterPrunesAMergedManifestByItsSummaries() {
        write(PARTITIONED, 0, 1);
        Tables.properties(path, Map.of("commit.manifest.min-count-to-merge", "2"));
        for (var id = 2; id < 6; id++) {
            write(PARTITIONED, id);
        }
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var result = ok(engine.execute("SELECT id FROM '" + path + "' WHERE p = 'p1' ORDER BY id"));
            assertEquals(List.of(1L, 3L, 5L), result.column("id").value().orElseThrow().values());
        }
    }

    @Test
    void testWithoutMergingEnabledNothingIsMerged() {
        write(DEFAULTS, 0);
        Tables.properties(path, Map.of("commit.manifest.min-count-to-merge", "2", "commit.manifest-merge.enabled",
                "false"));
        for (var id = 1; id < 4; id++) {
            write(DEFAULTS, id);
        }
        assertEquals(4, manifests().size());
    }

    private Set<String> avro() {
        try (Stream<Path> files = Files.list(path.resolve("metadata"))) {
            return files.map(Path::toString).filter(file -> file.endsWith("-m0.avro") || file.contains("-merged-"))
                    .collect(Collectors.toSet());
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @Test
    void testExpiryRemovesTheManifestsAMergeReplaced() {
        write(DEFAULTS, 0);
        Tables.properties(path, Map.of("commit.manifest.min-count-to-merge", "3"));
        for (var id = 1; id < 6; id++) {
            write(DEFAULTS, id);
        }
        final var before = avro();
        ok(new IcebergWriter(DEFAULTS).expire(STORAGE, root, 1, null));
        final var listed = new HashSet<String>();
        for (final var record : manifests()) {
            listed.add(Path.of(URI.create((String) record.get("manifest_path")).getPath()).toString());
        }
        assertEquals(listed, avro(), "only the current manifests are kept");
        assertTrue(avro().size() < before.size());
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L), ids());
    }

    @Test
    void testPositionDeletesStillApplyAfterTheirDataIsMerged() {
        write(DEFAULTS, 0, 1);
        Tables.properties(path, Map.of("write.delete.mode", "merge-on-read", "commit.manifest.min-count-to-merge",
                "3"));
        write(DEFAULTS, 2, 3);
        ok(new IcebergMutations(STORAGE, root, DEFAULTS).delete(DeleteTests.ids(id -> id == 1 || id == 2), null));
        for (var id = 4; id < 8; id++) {
            write(DEFAULTS, id);
        }
        assertEquals(List.of(0L, 3L, 4L, 5L, 6L, 7L), ids());
    }

    /**
     * A manifest past the target size is not merged, and the rest are packed into bins under it.
     */
    @Test
    void testTheTargetSizeBoundsEachMergedManifest() {
        write(DEFAULTS, 0);
        final var length = ((Number) manifests().getFirst().get("manifest_length")).longValue();
        // Room for two of the small manifests a bin, so four make two merged manifests.
        Tables.properties(path, Map.of("commit.manifest.min-count-to-merge", "4", "commit.manifest.target-size-bytes",
                String.valueOf(2 * length + length / 2)));
        for (var id = 1; id < 5; id++) {
            write(DEFAULTS, id);
        }
        final var list = manifests();
        assertEquals(3, list.size(), list.toString());
        assertEquals(List.of(1L, 2L, 2L), list.stream().map(record -> ((Number) record.get("added_files_count"))
                .longValue() + ((Number) record.get("existing_files_count")).longValue()).toList());
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L), ids());
    }

    /**
     * An attempt whose publish is lost leaves no merged manifest behind; the attempt that lands merges
     * anew.
     */
    @Test
    void testALostAttemptLeavesNoMergedManifest() {
        write(DEFAULTS, 0);
        Tables.properties(path, Map.of("commit.manifest.min-count-to-merge", "2"));
        write(DEFAULTS, 1);
        final var listing = IcebergBackend.filesystem();
        final var lost = new IcebergBackend() {
            @Override
            public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage,
                    final Location at, final boolean oversized) {
                return listing.current(storage, at, oversized);
            }

            @Override
            public Result<Long, ErrorDetails> commit(final Storage storage, final Location at, final Build build,
                    final boolean oversized) {
                // A first attempt built and lost, as a publish another writer won.
                ok(build.metadata(ok(current(storage, at, oversized)), 0));
                return listing.commit(storage, at, build, oversized);
            }
        };
        write(DEFAULTS.toBuilder().backend(lost).build(), 2);
        final var merged = avro().stream().filter(file -> file.contains("-merged-")).toList();
        assertEquals(1, merged.size(), merged.toString());
        assertEquals(List.of(0L, 1L, 2L), ids());
    }

    /**
     * A copy-on-write DELETE racing this writer's own merging append, which rewrites
     * the manifest the DELETE rewrites, is CONFLICT and runs again.
     */
    @Test
    void testADeleteRacingAMergingAppendRunsItAgain() {
        write(DEFAULTS, 0, 1);
        write(DEFAULTS, 2, 3);
        Tables.properties(path, Map.of("commit.manifest.min-count-to-merge", "2"));
        final var first = new AtomicBoolean(true);
        ok(new IcebergMutations(STORAGE, root, DEFAULTS).delete(chunk -> {
            if (first.getAndSet(false)) {
                write(DEFAULTS, 10);
            }
            final var answers = new ArrayList<Boolean>();
            for (final var id : chunk.column("id").value().orElseThrow().values()) {
                answers.add(id.equals(1L));
            }
            return BoolColumn.of("where", answers);
        }, null));
        assertEquals(List.of(0L, 2L, 3L, 10L), ids());
    }
}
