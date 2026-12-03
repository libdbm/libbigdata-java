package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How the published metadata evolves across writes: the metadata log and parent snapshots, properties, tags and
 * history kept by an append and an overwrite, an overwrite keeping each snapshot's schema for time travel, the
 * spec's nested column ids, name mapping and snapshot log, a writer and a reader refusing two metadata files of one
 * version, and the oversized-metadata override reading a normal file.
 */
@Timeout(60)
class MetadataEvolutionTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergOptions OVERWRITE = DEFAULTS.toBuilder().mode(IcebergWriteMode.OVERWRITE).build();
    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);
    private static final IcebergReader READER = new IcebergReader(DEFAULTS);
    private static final ScanOptions WHOLE = ScanOptions.defaults();
    private static final LocalStorage STORAGE = new LocalStorage();

    private static final Field ID = Field.of("id", DataType.INT64, false);

    private Path path;
    private Location root;

    /**
     * A required INT64 {@code id} column of {@code values}.
     */
    private static Table ids(final Long... values) {
        return table(List.of(ID), List.of(List.of(values)));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> json(final Path file) {
        try {
            return (Map<String, Object>) ok(JSON.parse(Files.readString(file), true));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> list(final Map<String, Object> metadata, final String key) {
        return (List<Map<String, Object>>) metadata.get(key);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(final Map<String, Object> metadata, final String key) {
        return (Map<String, Object>) metadata.get(key);
    }

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    /**
     * The metadata files, sorted by name.
     */
    private List<Path> files() {
        try (Stream<Path> files = Files.list(path.resolve("metadata"))) {
            return files.filter(file -> file.toString().endsWith(".metadata.json")).sorted().toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The last metadata file by name.
     */
    private Map<String, Object> current() {
        return json(files().getLast());
    }

    /**
     * The metadata log lists earlier files, and each snapshot names its parent.
     */
    @Nested
    class MetadataHistory {

        @Test
        void testMetadataLogListsEarlierFilesAndSnapshotsNameParents() {
            ok(WRITER.write(STORAGE, root, ids(1L)));
            ok(WRITER.write(STORAGE, root, ids(2L)));
            ok(new IcebergWriter(OVERWRITE).write(STORAGE, root, ids(3L)));
            final var files = files();
            assertEquals(3, files.size());
            final var metadata = json(files.getLast());
            final var log = list(metadata, "metadata-log");
            assertEquals(files.subList(0, 2).stream().map(file -> file.toAbsolutePath().toString()).toList(),
                    log.stream().map(entry -> URI.create((String) entry.get("metadata-file")).getPath()).toList());
            assertTrue(log.stream().allMatch(entry -> entry.get("timestamp-ms") instanceof Long));
            final var snapshots = list(metadata, "snapshots");
            assertFalse(snapshots.getFirst().containsKey("parent-snapshot-id"));
            for (var i = 1; i < snapshots.size(); i++) {
                assertEquals(snapshots.get(i - 1).get("snapshot-id"), snapshots.get(i).get("parent-snapshot-id"));
            }
            // Internal bookkeeping (IcebergMetadata's version and file) never leaks into published metadata.
            assertTrue(metadata.keySet().stream().noneMatch(key -> key.startsWith("_")));
        }

        /**
         * A current snapshot of -1 is none, so the first snapshot has no parent.
         */
        @Test
        void testACurrentSnapshotOfMinus1IsNone() {
            ok(WRITER.write(STORAGE, root, ids(1L)));
            // As an older writer records a table with no snapshot.
            Tables.patch(path, json -> {
                json.put("current-snapshot-id", -1L);
                json.put("snapshots", List.of());
                json.put("snapshot-log", List.of());
                json.put("refs", Map.of());
            });
            ok(WRITER.write(STORAGE, root, ids(2L)));
            final var metadata = current();
            final var snapshot = list(metadata, "snapshots").stream().filter(item -> item.get("snapshot-id")
                    .equals(metadata.get("current-snapshot-id"))).findFirst().orElseThrow();
            assertFalse(snapshot.containsKey("parent-snapshot-id"));
        }
    }

    /**
     * An append and an overwrite keep the properties, tags and snapshot history.
     */
    @Nested
    class Evolution {

        @Test
        void testAppendPreservesPropertiesTagsAndSnapshotHistory() {
            ok(WRITER.write(STORAGE, root, ids(1L)));
            // A user property and a tag, as an external engine would add them.
            Tables.patch(path, json -> {
                final var first = list(json, "snapshots").getFirst().get("snapshot-id");
                map(json, "properties").put("owner", "alice");
                map(json, "refs").put("v1", Map.of("snapshot-id", first, "type", "tag"));
            });
            ok(WRITER.write(STORAGE, root, ids(2L)));
            final var metadata = current();
            assertEquals("alice", map(metadata, "properties").get("owner"));
            assertTrue(map(metadata, "refs").containsKey("v1"));
            assertEquals(2, list(metadata, "snapshots").size());
        }

        @Test
        void testOverwriteRetainsPriorSnapshotsTimeTravel() {
            ok(WRITER.write(STORAGE, root, ids(1L)));
            final var first = list(current(), "snapshots").getFirst().get("snapshot-id");
            ok(new IcebergWriter(OVERWRITE).write(STORAGE, root, ids(2L)));
            final var snapshots = list(current(), "snapshots");
            assertEquals(2, snapshots.size());
            assertTrue(snapshots.stream().anyMatch(snapshot -> snapshot.get("snapshot-id").equals(first)));
        }
    }

    /**
     * An overwrite that changes the schema keeps the prior one, which time travel reads by.
     */
    @Nested
    class PerSnapshotSchema {

        @Test
        void testASchemaChangingOverwriteKeepsThePriorSchemaBindsByIt() {
            ok(WRITER.write(STORAGE, root, table(List.of(ID, Field.of("name", DataType.STRING, false)),
                    List.of(List.of(1L), List.of("a")))));
            final var old = (Long) list(current(), "snapshots").getFirst().get("snapshot-id");
            ok(new IcebergWriter(OVERWRITE).write(STORAGE, root, table(List.of(Field.of("value", DataType.FLOAT64,
                    false)), List.of(List.of(3.5)))));
            final var metadata = current();
            assertEquals(2, list(metadata, "schemas").size());
            assertNotEquals(0L, metadata.get("current-schema-id"));
            // Time travel to the old snapshot decodes under the old schema.
            final var before = ok(new IcebergReader(DEFAULTS.toBuilder().snapshot(old).build()).read(STORAGE, root,
                    WHOLE));
            assertEquals(List.of("id", "name"), before.schema().fields().stream().map(Field::name).toList());
            assertEquals(List.of("a"), before.column("name").value().orElseThrow().values());
            // A current read uses the new schema.
            final var now = ok(READER.read(STORAGE, root, WHOLE));
            assertEquals(List.of("value"), now.schema().fields().stream().map(Field::name).toList());
        }
    }

    /**
     * The spec's {@code last-column-id}, nested name mapping and snapshot log.
     */
    @Nested
    class Completeness {

        /**
         * A required {@code id} and a nullable list of INT64 {@code tags}.
         */
        private void nested() {
            final var tags = Field.nested("tags", DataType.LIST, List.of(Field.of("item", DataType.INT64)));
            ok(WRITER.write(STORAGE, root, table(List.of(ID, tags), List.of(List.of(1L), List.of(List.of(10L,
                    20L))))));
        }

        @Test
        void testLastColumnIdCountsNestedIdsNotTopLevelFields() {
            nested();
            // Depth-first ids: id 1, tags 2, tags.element 3; not the 2 top-level fields.
            assertEquals(3L, current().get("last-column-id"));
        }

        @Test
        @SuppressWarnings("unchecked")
        void testNameMappingRecursesIntoTheListElement() {
            nested();
            final var mapping = (List<Map<String, Object>>) ok(JSON.parse((String) map(current(), "properties")
                    .get("schema.name-mapping.default"), true));
            final var tags = mapping.stream().filter(entry -> ((List<?>) entry.get("names")).contains("tags"))
                    .findFirst().orElseThrow();
            // The list entry carries a nested element with its own field id.
            final var inner = (List<Map<String, Object>>) tags.get("fields");
            assertEquals(1, inner.size());
            assertEquals(List.of("element"), inner.getFirst().get("names"));
            assertEquals(3L, inner.getFirst().get("field-id"));
        }

        @Test
        void testSnapshotLogAccumulatesOneEntryPerCommit() {
            nested();
            assertEquals(1, list(current(), "snapshot-log").size());
            nested();
            final var log = list(current(), "snapshot-log");
            assertEquals(2, log.size());
            // Each entry pairs a timestamp with the snapshot it installed.
            assertTrue(log.getLast().keySet().containsAll(List.of("timestamp-ms", "snapshot-id")));
        }
    }

    /**
     * A writer refuses to append over two metadata files of one version.
     */
    @Nested
    class WriterSplitBrain {

        @Test
        void testAnAppendFailsClosedOnTwoSameVersionMetadataFiles() throws IOException {
            ok(WRITER.write(STORAGE, root, ids(1L)));
            // The current metadata again under a second name of the same version, as an engine writing
            // <n>-<uuid> names would.
            final var latest = Tables.latest(path);
            final var number = Tables.version(latest.getFileName().toString());
            Files.copy(latest, path.resolve("metadata/" + String.format("%05d", number) + "-duplicate.metadata.json"));
            failsWith(WRITER.write(STORAGE, root, ids(2L)), Kind.CORRUPT);
        }
    }

    /**
     * A reader fails on two metadata files of one version, instead of picking one.
     */
    @Nested
    class VersionCollision {

        @Test
        void testTwoMetadataFilesSharingAVersionThrowInsteadOfASilentPick() throws IOException {
            ok(WRITER.write(STORAGE, root, table(List.of(Field.of("id", DataType.INT64)), List.of(List.of(1L)))));
            final var latest = Tables.latest(path);
            final var prefix = String.format("%05d", Tables.version(latest.getFileName().toString()));
            Files.writeString(path.resolve("metadata/" + prefix + "-00000000000000000000000000000000.metadata.json"),
                    Files.readString(latest));
            failsWith(READER.read(STORAGE, root, WHOLE), Kind.CORRUPT, "split-brain");
        }
    }

    /**
     * The oversized-metadata override reads a normal metadata file.
     */
    @Nested
    class Unreadable {

        @Test
        void testReadMetadataJsonAllowOversizedReadsANormalFile() {
            ok(WRITER.write(STORAGE, root, table(List.of(Field.of("a", DataType.INT64, false)),
                    List.of(List.of(1L)))));
            assertTrue(ok(IcebergCatalog.filesystem().current(STORAGE, root, true)).isPresent());
        }
    }
}
