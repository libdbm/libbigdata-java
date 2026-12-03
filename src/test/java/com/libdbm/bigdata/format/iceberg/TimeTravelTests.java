package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Snapshot selection, the fail-closed lookups and the metadata names over tables written here and edited as another
 * engine would: a write/read round-trip read at each snapshot, snapshot selection and metadata names, and a dangling
 * {@code current-snapshot-id} failing closed.
 */
@Timeout(60)
class TimeTravelTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);
    private static final ScanOptions WHOLE = ScanOptions.defaults();
    private static final LocalStorage STORAGE = new LocalStorage();

    private static final Field ID = Field.of("id", DataType.INT64, false);
    private static final Field NAME = Field.of("name", DataType.STRING, false);

    private Path path;
    private Location root;

    /**
     * A required INT64 {@code id} column of {@code values}.
     */
    private static Table ids(final Long... values) {
        return table(List.of(ID), List.of(List.of(values)));
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> list(final Map<String, Object> metadata, final String key) {
        return (List<Map<String, Object>>) metadata.get(key);
    }

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    /**
     * The table read with {@code options}.
     */
    private Table read(final IcebergOptions options) {
        return ok(new IcebergReader(options).read(STORAGE, root, WHOLE));
    }

    /**
     * A write/read round-trip, read at each snapshot: {@code id} and {@code name}, each name {@code n<id>}.
     */
    @Nested
    class RoundTrip {

        private static Table rows(final List<Long> ids) {
            return table(List.of(ID, NAME), List.of(ids, ids.stream().map(id -> "n" + id).toList()));
        }

        /**
         * Each row's {@code id} to its {@code name}.
         */
        private Map<Object, Object> names(final IcebergOptions options) {
            final var out = new LinkedHashMap<Object, Object>();
            read(options).rows().forEach(row -> out.put(row.get("id"), row.get("name")));
            return out;
        }

        /**
         * Applies {@code edit} to each snapshot of the newest metadata file, in place.
         */
        private void snapshots(final Consumer<Map<String, Object>> edit) {
            Tables.patch(path, json -> list(json, "snapshots").forEach(edit));
        }

        @Test
        void testTimeTravelBySnapshotId() {
            ok(WRITER.write(STORAGE, root, rows(List.of(1L, 2L, 3L))));
            ok(WRITER.write(STORAGE, root, rows(List.of(4L, 5L))));
            // The first snapshot holds the initial 3 rows.
            final var first = (Long) list(ok(new IcebergReader(DEFAULTS).metadata(STORAGE, root)).json(),
                    "snapshots").getFirst().get("snapshot-id");
            assertEquals(Map.of(1L, "n1", 2L, "n2", 3L, "n3"), names(DEFAULTS.toBuilder().snapshot(first).build()));
        }

        /**
         * With both a snapshot id and a time the id wins; the time alone, before the first snapshot, is MISSING.
         */
        @Test
        void testTheSnapshotIdWinsOverATime() {
            ok(WRITER.write(STORAGE, root, rows(List.of(1L, 2L, 3L))));
            ok(WRITER.write(STORAGE, root, rows(List.of(4L, 5L))));
            final var first = (Long) list(ok(new IcebergReader(DEFAULTS).metadata(STORAGE, root)).json(),
                    "snapshots").getFirst().get("snapshot-id");
            final var early = Instant.ofEpochMilli(0);
            assertEquals(Map.of(1L, "n1", 2L, "n2", 3L, "n3"), names(DEFAULTS.toBuilder().snapshot(first).asOf(early)
                    .build()));
            failsWith(new IcebergReader(DEFAULTS.toBuilder().asOf(early).build()).read(STORAGE, root, WHOLE),
                    Kind.MISSING);
        }

        @Test
        void testASnapshotWithAnUnresolvableSchemaIdFailsClosed() {
            ok(WRITER.write(STORAGE, root, rows(List.of(1L, 2L))));
            // Not in schemas.
            snapshots(snapshot -> snapshot.put("schema-id", 999L));
            failsWith(new IcebergReader(DEFAULTS).read(STORAGE, root, WHOLE), Kind.CORRUPT);
        }

        @Test
        void testASnapshotWithNoSchemaIdReadsLegacyFallback() {
            ok(WRITER.write(STORAGE, root, rows(List.of(1L, 2L))));
            snapshots(snapshot -> snapshot.remove("schema-id"));
            assertEquals(Map.of(1L, "n1", 2L, "n2"), names(DEFAULTS));
        }
    }

    /**
     * Snapshot selection by time and id, and the metadata names a reader takes.
     */
    @Nested
    class Selection {

        private static byte[] gzip(final byte[] bytes) {
            final var out = new ByteArrayOutputStream();
            try (var zipped = new GZIPOutputStream(out)) {
                zipped.write(bytes);
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            }
            return out.toByteArray();
        }

        /**
         * The ids read as of {@code at} epoch milliseconds, or currently when null.
         */
        private Set<Object> ids(final Long at) {
            final var options = at == null ? DEFAULTS : DEFAULTS.toBuilder().asOf(Instant.ofEpochMilli(at)).build();
            final var out = new LinkedHashSet<Object>();
            read(options).rows().forEach(row -> out.add(row.get("id")));
            return out;
        }

        /**
         * Two appends, then a rollback to the first recorded in the snapshot-log.
         */
        private Times rolledBack() {
            ok(WRITER.write(STORAGE, root, TimeTravelTests.ids(1L)));
            ok(WRITER.write(STORAGE, root, TimeTravelTests.ids(2L)));
            final var times = new long[3];
            Tables.patch(path, json -> {
                final var snapshots = list(json, "snapshots");
                times[0] = (Long) snapshots.getFirst().get("timestamp-ms");
                times[1] = (Long) snapshots.getLast().get("timestamp-ms");
                times[2] = times[1] + 1000;
                final var first = snapshots.getFirst().get("snapshot-id");
                json.put("current-snapshot-id", first);
                final var log = new ArrayList<Object>(list(json, "snapshot-log"));
                log.add(Map.of("timestamp-ms", times[2], "snapshot-id", first));
                json.put("snapshot-log", log);
            });
            return new Times(times[0], times[1], times[2]);
        }

        /**
         * Renumbers the metadata files from 1, as the Hadoop catalog does, the highest first.
         */
        private void hadoop() throws IOException {
            final List<Path> files;
            try (Stream<Path> listed = Files.list(path.resolve("metadata"))) {
                files = listed.filter(file -> Tables.version(file.getFileName().toString()) != null)
                        .sorted(Comparator.comparing((Path file) -> Tables.version(file.getFileName().toString()))
                                .reversed())
                        .toList();
            }
            for (final var file : files) {
                final var number = Tables.version(file.getFileName().toString());
                Files.move(file, path.resolve("metadata/v" + (number + 1) + ".metadata.json"));
            }
            Files.writeString(path.resolve("metadata/version-hint.text"), String.valueOf(files.size()));
        }

        @Test
        void testAsOfFollowsSnapshotLogThroughARollback() {
            final var times = rolledBack();
            assertEquals(Set.of(1L), ids(times.first()));
            assertEquals(Set.of(1L, 2L), ids(times.second()));
            assertEquals(Set.of(1L), ids(times.rollback() + 1));
        }

        @Test
        void testAsOfBeforeTheFirstSnapshotIsMissing() {
            final var times = rolledBack();
            final var options = DEFAULTS.toBuilder().asOf(Instant.ofEpochMilli(times.first() - 1)).build();
            failsWith(new IcebergReader(options).read(STORAGE, root, WHOLE), Kind.MISSING, "older than");
        }

        @Test
        void testHadoopCatalogVNMetadataJsonFilesRead() throws IOException {
            ok(WRITER.write(STORAGE, root, TimeTravelTests.ids(1L)));
            ok(WRITER.write(STORAGE, root, TimeTravelTests.ids(2L)));
            hadoop();
            assertEquals(Set.of(1L, 2L), ids(null));
            assertEquals(2, scanned());
        }

        @Test
        void testAnEmptyNewestMetadataFileNeverServesAnOlderSnapshot() throws IOException {
            ok(WRITER.write(STORAGE, root, TimeTravelTests.ids(1L)));
            ok(WRITER.write(STORAGE, root, TimeTravelTests.ids(2L)));
            // An empty file with no marker, as a crashed 2.x writer leaves.
            final var empty = path.resolve("metadata/v1.metadata.json");
            Files.write(empty, new byte[0]);
            failsWith(new IcebergReader(DEFAULTS).read(STORAGE, root, WHOLE), Kind.CORRUPT, "Iceberg metadata "
                    + Location.file(empty.toString()) + " is empty: a crashed publish of an earlier version can leave "
                    + "one; if no writer is running, clear it with LocalStorage.recover(location, true)");
        }

        @Test
        void testGzipMetadataThatInflatesPastTheCapIsALimit() throws IOException {
            ok(WRITER.write(STORAGE, root, TimeTravelTests.ids(1L)));
            final var padding = new byte[Math.toIntExact(Limits.METADATA + 1)];
            Arrays.fill(padding, (byte) 0x20);
            Files.write(path.resolve("metadata/v1.gz.metadata.json"), gzip(padding));
            failsWith(new IcebergReader(DEFAULTS).read(STORAGE, root, WHOLE), Kind.LIMIT, "inflates past");
        }

        @Test
        void testGzipCompressedMetadataReads() throws IOException {
            ok(WRITER.write(STORAGE, root, TimeTravelTests.ids(1L)));
            ok(WRITER.write(STORAGE, root, TimeTravelTests.ids(2L)));
            hadoop();
            final var plain = path.resolve("metadata/v2.metadata.json");
            Files.write(path.resolve("metadata/v2.gz.metadata.json"), gzip(Files.readAllBytes(plain)));
            Files.delete(plain);
            assertEquals(Set.of(1L, 2L), ids(null));
            assertEquals(2, scanned());
        }

        /**
         * The rows the registry's scan of the table reads.
         */
        private long scanned() {
            return ok(ok(Formats.installed().open(STORAGE, root, Context.empty())).read(WHOLE)).size();
        }

        /**
         * The first, second and rollback times of {@link #rolledBack}.
         */
        private record Times(long first, long second, long rollback) {
        }
    }

    /**
     * A {@code current-snapshot-id} that matches no snapshot fails closed.
     */
    @Nested
    class Dangling {

        @Test
        void testADanglingCurrentSnapshotIdFailsClosed() {
            ok(WRITER.write(STORAGE, root, ids(1L, 2L, 3L)));
            // Matches no snapshot.
            Tables.patch(path, json -> json.put("current-snapshot-id", 999999999L));
            failsWith(new IcebergReader(DEFAULTS).read(STORAGE, root, WHOLE), Kind.CORRUPT);
        }
    }
}
