package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.ReplayTests.METADATA;
import static com.libdbm.bigdata.format.delta.ReplayTests.PROTOCOL;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.add;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.format.delta.ReplayTests.fixtures;
import static com.libdbm.bigdata.format.delta.ReplayTests.oracle;
import static com.libdbm.bigdata.format.delta.ReplayTests.remove;
import static com.libdbm.bigdata.format.delta.ReplayTests.show;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checkpoints ({@link Checkpoints}, {@link DeltaLog#checkpoint}): the fixtures' snapshots from their Parquet
 * checkpoints against the reference snapshots, with and without {@code _last_checkpoint} and without the checkpoints;
 * the Parquet form written as the protocol has it and read back; a JSON checkpoint read, and its order against a
 * standard checkpoint; a V2 checkpoint; a zero-byte checkpoint.
 */
class CheckpointTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final List<String> TABLES = List.of("rs_checkpoint", "rs_multipart", "rs_cleaned");

    /**
     * A copy of the fixture {@code name} under {@code dir}.
     */
    private static Path copy(final String name, final Path dir) throws IOException, URISyntaxException {
        final var source = fixtures().resolve(name);
        final var target = dir.resolve(name);
        try (var paths = Files.walk(source)) {
            for (final var path : paths.toList()) {
                final var copy = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(copy);
                } else {
                    Files.copy(path, copy);
                }
            }
        }
        return target;
    }

    private static DeltaLog log(final Path table) {
        return new DeltaLog(LOCAL, Location.file(table.toString()));
    }

    private static Path log(final Path table, final String name) {
        return table.resolve("_delta_log").resolve(name);
    }

    /**
     * The reference snapshots of {@code name}, by version.
     */
    private static Map<Long, String> reference(final String name) throws IOException, URISyntaxException {
        final var found = new HashMap<Long, String>();
        for (final var line : oracle()) {
            final var parts = line.split("\\|");
            if (parts[0].equals(name) && !parts[1].equals("time")) {
                found.put(Long.parseLong(parts[1]), line);
            }
        }
        return found;
    }

    private static Set<String> keys(final DeltaLog.Snapshot snapshot) {
        return snapshot.files().stream().map(Add::key).collect(Collectors.toSet());
    }

    private static Set<String> keys(final String line) {
        return new HashSet<>(List.of(line.substring(line.lastIndexOf('|') + 1).split(",")));
    }

    private static String text(final MemoryStorage storage, final Location location) {
        try (var input = ok(storage.open(location))) {
            return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8);
        }
    }

    @Nested
    class Fixtures {

        @Test
        void testEveryFixtureFoldsFromItsCheckpoints() throws IOException, URISyntaxException {
            var checked = 0;
            for (final var name : TABLES) {
                final var log = log(fixtures().resolve(name));
                final var reference = reference(name);
                for (final var version : ok(log.versions())) {
                    assertEquals(reference.get(version), show(name, ok(log.snapshot(version, null))));
                    checked++;
                }
            }
            assertEquals(27, checked);
        }

        @Test
        void testCheckpointsAreFoundWithoutLastCheckpoint(@TempDir final Path dir)
                throws IOException, URISyntaxException {
            for (final var name : TABLES) {
                final var table = copy(name, dir);
                Files.delete(log(table, "_last_checkpoint"));
                final var log = log(table);
                final var reference = reference(name);
                for (final var version : ok(log.versions())) {
                    assertEquals(reference.get(version), show(name, ok(log.snapshot(version, null))));
                }
            }
            // delta-rs's rs_cleaned: checkpoints at 7 and 9, the commits before 7 cleaned up.
            final var cleaned = log(dir.resolve("rs_cleaned"));
            assertEquals(List.of(7L, 8L, 9L), ok(cleaned.versions()));
            assertEquals(8, ok(cleaned.snapshot(7L, null)).files().size());
        }

        @Test
        void testWithoutTheirCheckpointsTheFixturesFoldFromTheirCommits(@TempDir final Path dir)
                throws IOException, URISyntaxException {
            for (final var name : List.of("rs_checkpoint", "rs_multipart")) {
                final var table = copy(name, dir);
                try (var files = Files.list(table.resolve("_delta_log"))) {
                    for (final var file : files.toList()) {
                        if (file.getFileName().toString().contains(".checkpoint.")) {
                            Files.delete(file);
                        }
                    }
                }
                final var log = log(table);
                final var reference = reference(name);
                for (final var version : ok(log.versions())) {
                    assertEquals(keys(reference.get(version)), keys(ok(log.snapshot(version, null))));
                }
            }
            // Without its checkpoints, a cleaned-up log has a gap from version 0.
            final var cleaned = copy("rs_cleaned", dir);
            Files.delete(log(cleaned, "00000000000000000007.checkpoint.parquet"));
            Files.delete(log(cleaned, "00000000000000000009.checkpoint.parquet"));
            failsWith(log(cleaned).snapshot(null, null), Kind.CORRUPT, "version 0 is missing");
        }

        @Test
        void testTheReadStartsAtTheCheckpointNotVersionZero(@TempDir final Path dir)
                throws IOException, URISyntaxException {
            final var table = copy("rs_checkpoint", dir);
            Files.writeString(log(table, "00000000000000000002.json"), "not json\n");
            final var log = log(table);
            assertEquals(21, ok(log.snapshot(null, null)).files().size());
            assertEquals(19, ok(log.snapshot(10L, null)).files().size());
            failsWith(log.snapshot(8L, null), Kind.CORRUPT);
        }

        @Test
        void testAGapAfterTheCheckpointIsCorrupt(@TempDir final Path dir) throws IOException, URISyntaxException {
            final var table = copy("rs_checkpoint", dir);
            Files.delete(log(table, "00000000000000000010.json"));
            failsWith(log(table).snapshot(null, null), Kind.CORRUPT, "version 10 is missing");
        }

        @Test
        void testAnIncompleteMultipartCheckpointIsNotUsed(@TempDir final Path dir)
                throws IOException, URISyntaxException {
            final var table = copy("rs_multipart", dir);
            Files.delete(log(table, "00000000000000000009.checkpoint.0000000002.0000000002.parquet"));
            assertEquals(List.of(), ok(Malformed.capture(() -> Checkpoints.find(LOCAL,
                    Location.file(table.toString())))));
            // The fold starts at version 0 instead, in commit order.
            final var snapshot = ok(log(table).snapshot(null, null));
            assertEquals(keys(reference("rs_multipart").get(11L)), keys(snapshot));
            assertTrue(snapshot.files().getFirst().path().contains("9d69cff0"));
        }

        @Test
        void testAMultipartCheckpointIsFoundWithItsPartsInOrder() throws URISyntaxException {
            final var root = Location.file(fixtures().resolve("rs_multipart").toString());
            final var found = ok(Malformed.capture(() -> Checkpoints.find(LOCAL, root)));
            assertEquals(1, found.size());
            assertEquals(9, found.getFirst().version());
            assertEquals(List.of("00000000000000000009.checkpoint.0000000001.0000000002.parquet",
                    "00000000000000000009.checkpoint.0000000002.0000000002.parquet"),
                    found.getFirst().files().stream().map(Location::name).toList());
        }

        /**
         * A sidecar linked out of the table is refused before its target is looked at: DENIED, not missing.
         */
        @Test
        void testAV2CheckpointSidecarLinkedOutOfTheTableIsDenied(@TempDir final Path dir)
                throws IOException, URISyntaxException {
            final var table = copy("rs_checkpoint", dir.resolve("t"));
            final var checkpoint = log(table, "00000000000000000009.checkpoint.parquet");
            Files.delete(checkpoint);
            final var schema = ok(Schema.of(List.of(Field.nested("sidecar", DataType.STRUCT,
                    List.of(Field.of("path", DataType.STRING))))));
            final var rows = ok(Table.rows("checkpoint", List.of(Map.of("sidecar", Map.of("path", "x.parquet"))),
                    schema));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(checkpoint.toString()), rows));
            final var sidecars = Files.createDirectories(table.resolve("_delta_log").resolve("_sidecars"));
            Files.createSymbolicLink(sidecars.resolve("x.parquet"), dir.resolve("outside.parquet"));
            failsWith(log(table).snapshot(null, null), Kind.DENIED);
        }

        @Test
        void testAV2CheckpointWhoseSidecarIsMissingIsCorrupt(@TempDir final Path dir)
                throws IOException, URISyntaxException {
            final var table = copy("rs_checkpoint", dir);
            final var checkpoint = log(table, "00000000000000000009.checkpoint.parquet");
            Files.delete(checkpoint);
            final var schema = ok(Schema.of(List.of(Field.nested("sidecar", DataType.STRUCT,
                    List.of(Field.of("path", DataType.STRING))))));
            final var rows = ok(Table.rows("checkpoint", List.of(Map.of("sidecar", Map.of("path", "x.parquet"))),
                    schema));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(checkpoint.toString()), rows));
            // V2 checkpoints are read: a sidecar the checkpoint names and the log lacks holds
            // files no reader can know.
            failsWith(log(table).snapshot(null, null), Kind.CORRUPT, "Delta V2 checkpoint at version 9 in "
                    + Location.file(table.toString()) + " names the sidecar x.parquet, which is missing");
        }

        @Test
        void testTheRemoveRowsOfAParquetCheckpointAreSkipped() {
            // A remove row after the add of the same path: the rows are unordered, so the add stays live.
            final var storage = new MemoryStorage();
            final var schema = ok(Schema.of(List.of(
                    Field.nested("metaData", DataType.STRUCT, List.of(Field.of("id", DataType.STRING),
                            Field.of("schemaString", DataType.STRING))),
                    Field.nested("add", DataType.STRUCT, List.of(Field.of("path", DataType.STRING),
                            Field.of("size", DataType.INT64), Field.of("dataChange", DataType.BOOLEAN))),
                    Field.nested("remove", DataType.STRUCT, List.of(Field.of("path", DataType.STRING),
                            Field.of("dataChange", DataType.BOOLEAN))))));
            final var rows = new ArrayList<Map<String, Object>>();
            rows.add(Map.of("metaData", Map.of("id", "t", "schemaString", "{\"type\":\"struct\",\"fields\":[]}")));
            rows.add(Map.of("add", Map.of("path", "a", "size", 5L, "dataChange", false)));
            rows.add(Map.of("remove", Map.of("path", "a", "dataChange", true)));
            rows.add(Map.of("remove", Map.of("path", "b", "dataChange", true)));
            rows.add(Map.of("add", Map.of("path", "b", "size", 6L, "dataChange", false)));
            final var table = ok(Table.rows("checkpoint", rows, schema));
            ok(new ParquetWriter(ParquetOptions.defaults()).write(storage,
                    ROOT.child("_delta_log/00000000000000000000.checkpoint.parquet").value(), table));
            commit(storage, 0, METADATA);
            commit(storage, 1, add("c"));
            final var snapshot = ok(new DeltaLog(storage, ROOT).snapshot(null, null));
            assertEquals(List.of("a", "b", "c"), snapshot.files().stream().map(Add::path).toList());
            assertEquals(5, snapshot.files().getFirst().size());
            assertEquals("t", snapshot.metadata().id());
        }

        @Test
        void testAZeroByteCheckpointIsCorrupt(@TempDir final Path dir) throws IOException, URISyntaxException {
            final var table = copy("rs_checkpoint", dir);
            Files.write(log(table, "00000000000000000009.checkpoint.parquet"), new byte[0]);
            failsWith(log(table).snapshot(null, null), Kind.CORRUPT);
            Files.write(log(table, "00000000000000000010.checkpoint.json"), new byte[0]);
            failsWith(log(table).snapshot(null, null), Kind.CORRUPT, "Delta checkpoint "
                    + Location.file(log(table, "00000000000000000010.checkpoint.json").toString()) + " is empty");
        }
    }

    @Nested
    class Written {

        private final MemoryStorage storage = new MemoryStorage();

        private Location at(final String name) {
            return ROOT.child("_delta_log/" + name).value();
        }

        private void build() {
            commit(storage, 0, PROTOCOL, METADATA, add("a"), add("b"));
            commit(storage, 1, add("c"), remove("a"));
            commit(storage, 2, add("d"));
        }

        /**
         * The rows of the Parquet checkpoint at {@code version}.
         */
        private List<Map<String, Object>> rows(final long version) {
            return ok(new ParquetReader(ParquetOptions.defaults()).read(storage, at(Checkpoints.name(version)),
                    ScanOptions.defaults())).rows();
        }

        /**
         * The JSON form an earlier version of the library wrote of the snapshot at {@code version}.
         */
        private void json(final DeltaLog log, final long version) {
            final var snapshot = ok(log.snapshot(version, null));
            final var lines = new ArrayList<String>();
            snapshot.protocol().ifPresent(protocol -> lines.add(Actions.write(protocol)));
            lines.add(Actions.write(snapshot.metadata()));
            snapshot.files().forEach(file -> lines.add(Actions.write(file)));
            ok(storage.publish(at(String.format("%020d.checkpoint.json", version)), (String.join("\n", lines)
                    + "\n").getBytes(StandardCharsets.UTF_8)));
        }

        @Test
        void testTheParquetFormIsWrittenAsTheProtocolHasIt() {
            build();
            final var log = new DeltaLog(storage, ROOT);
            ok(log.checkpoint(1));
            assertEquals("00000000000000000001.checkpoint.parquet", Checkpoints.name(1));
            final var rows = rows(1);
            assertEquals(4, rows.size());
            // A row per action, the other actions null.
            final var protocol = new LinkedHashMap<String, Object>();
            protocol.put("minReaderVersion", 1L);
            protocol.put("minWriterVersion", 2L);
            protocol.put("readerFeatures", null);
            protocol.put("writerFeatures", null);
            assertEquals(protocol, rows.getFirst().get("protocol"));
            assertEquals(Arrays.asList(null, null, null, null, null), Stream.of("metaData", "add", "remove", "txn",
                    "domainMetadata").map(rows.getFirst()::get).toList());
            final var metadata = (Map<?, ?>) rows.get(1).get("metaData");
            assertEquals("t", metadata.get("id"));
            assertEquals(Map.of("provider", "parquet", "options", Map.of()), metadata.get("format"));
            assertEquals(List.of(), metadata.get("partitionColumns"));
            assertEquals(List.of("b", "c"), rows.subList(2, 4).stream().map(row -> ((Map<?, ?>) row.get("add"))
                    .get("path")).toList());
            assertEquals(Map.of(), ((Map<?, ?>) rows.get(2).get("add")).get("partitionValues"));
            assertEquals(List.of("protocol", "metaData", "add", "remove", "txn", "domainMetadata"),
                    Checkpoints.SCHEMA.fields().stream().map(Field::name).toList());
            assertEquals("{\"version\":1,\"size\":4}\n", text(storage, at(Checkpoints.POINTER)));
            assertEquals(List.of(Replay.name(0), Checkpoints.name(1), Replay.name(1), Replay.name(2),
                    Checkpoints.POINTER),
                    storage.list(ok(ROOT.child("_delta_log"))).map(entry -> ok(entry)
                            .location().name()).sorted().toList());
        }

        @Test
        void testTheParquetFormIsReadBack() {
            build();
            final var log = new DeltaLog(storage, ROOT);
            final var before = ok(log.snapshot(null, null));
            ok(log.checkpoint(1));
            // The commits at and before the checkpoint are not read.
            ok(storage.delete(at(Replay.name(0))));
            ok(storage.delete(at(Replay.name(1))));
            commit(storage, 1, "not json");
            log.refresh();
            // The tombstone of a, with no deletionTimestamp, is past the retention, so the checkpoint drops it.
            assertEquals(List.of("a"), before.tombstones().stream().map(Remove::path).toList());
            assertEquals(new Snapshot(2, before.protocol(), before.metadata(), before.files()),
                    ok(log.snapshot(null, null)));
            assertEquals(List.of("b", "c"), ok(log.snapshot(1L, null)).files().stream().map(Add::path).toList());
            failsWith(log.snapshot(0L, null), Kind.MISSING, "Version 0 not found");
        }

        @Test
        void testTheJSONFormIsStillRead() {
            build();
            final var log = new DeltaLog(storage, ROOT);
            final var before = ok(log.snapshot(null, null));
            json(log, 1);
            ok(storage.delete(at(Replay.name(0))));
            ok(storage.delete(at(Replay.name(1))));
            commit(storage, 1, "not json");
            log.refresh();
            // The JSON form holds no tombstones.
            assertEquals(new Snapshot(2, before.protocol(), before.metadata(), before.files()),
                    ok(log.snapshot(null, null)));
            assertEquals(List.of("b", "c"), ok(log.snapshot(1L, null)).files().stream().map(Add::path).toList());
        }

        @Test
        void testACheckpointWithoutAProtocolHasNone() {
            commit(storage, 0, METADATA, add("a"));
            final var log = new DeltaLog(storage, ROOT);
            ok(log.checkpoint(0));
            final var rows = rows(0);
            assertEquals(2, rows.size());
            assertEquals("t", ((Map<?, ?>) rows.getFirst().get("metaData")).get("id"));
            assertTrue(rows.stream().allMatch(row -> row.get("protocol") == null));
            ok(storage.delete(at(Replay.name(0))));
            commit(storage, 0, "garbage");
            assertTrue(ok(log.snapshot(null, null)).protocol().isEmpty());
        }

        @Test
        void testACheckpointOfAnUnknownVersionIsMissing() {
            build();
            failsWith(new DeltaLog(storage, ROOT).checkpoint(7), Kind.MISSING, "Version 7 not found");
        }

        @Test
        void testTheJSONFormIsReadBeforeAStandardOneOfTheSameVersion(@TempDir final Path dir)
                throws IOException, URISyntaxException {
            final var table = copy("rs_checkpoint", dir);
            final var log = log(table);
            final var lines = new ArrayList<String>();
            final var snapshot = ok(log.snapshot(9L, null));
            snapshot.protocol().ifPresent(protocol -> lines.add(Actions.write(protocol)));
            lines.add(Actions.write(snapshot.metadata()));
            snapshot.files().forEach(file -> lines.add(Actions.write(file)));
            Files.writeString(log(table, "00000000000000000009.checkpoint.json"), String.join("\n", lines) + "\n");
            final var found = ok(Malformed.capture(() -> Checkpoints.find(LOCAL, Location.file(table.toString()))));
            assertEquals(List.of(false, true), found.stream().map(Checkpoints.Checkpoint::json).toList());
            // A standard checkpoint the fold would fail on is never read.
            Files.writeString(log(table, "00000000000000000009.checkpoint.parquet"), "garbage");
            final var reference = reference("rs_checkpoint");
            for (final var version : List.of(9L, 10L, 11L)) {
                assertEquals(reference.get(version), show("rs_checkpoint", ok(log.snapshot(version, null))));
            }
        }

        @Test
        void testALargeCheckpointIsHandedToTheWriterInBatches() {
            final var lines = new ArrayList<String>();
            lines.add(METADATA);
            final var padding = "x".repeat(200);
            for (var file = 0; file < 12_000; file++) {
                lines.add(add(padding + file));
            }
            ok(storage.publish(at(Replay.name(0)), (String.join("\n", lines) + "\n").getBytes(
                    StandardCharsets.UTF_8)));
            final var log = new DeltaLog(storage, ROOT);
            ok(log.checkpoint(0));
            assertEquals("{\"version\":0,\"size\":12001}\n", text(storage, at(Checkpoints.POINTER)));
            ok(storage.delete(at(Replay.name(0))));
            ok(storage.publish(at(Replay.name(0)), "garbage\n".getBytes(StandardCharsets.UTF_8)));
            assertEquals(12_000, ok(log.snapshot(null, null)).files().size());
        }

        @Test
        void testAFailedCheckpointLeavesNothing() {
            final Fault fault = (operation, location) -> operation == Fault.Operation.WRITE
                    ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "disk full"), false))
                    : Optional.empty();
            final var faulty = new MemoryStorage(fault);
            ok(faulty.publish(ROOT.child("_delta_log/" + Replay.name(0)).value(),
                    (METADATA + "\n").getBytes(StandardCharsets.UTF_8)));
            failsWith(new DeltaLog(faulty, ROOT).checkpoint(0), Kind.IO, "disk full");
            assertEquals(List.of(Replay.name(0)), faulty.list(ROOT, true).map(entry -> ok(entry).location().name())
                    .toList());
        }
    }
}
