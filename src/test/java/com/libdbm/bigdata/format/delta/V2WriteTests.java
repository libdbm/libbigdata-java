package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tables of V2 checkpoints written here. The {@code v2} option
 * creates a table so (protocol 3 and 7 with {@code v2Checkpoint}, {@code delta.checkpointPolicy=v2}) or upgrades one in
 * its write's commit; its checkpoints are UUID-named, with a {@code checkpointMetadata} row, the file actions in
 * sidecars past a limit; each reads back through the checkpoint alone.
 */
class V2WriteTests {

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("p",
            DataType.STRING)));

    @TempDir
    Path directory;

    /**
     * Twelve one-row writes, ids 0 to 11, into the table at {@code root}, partitioned by p.
     */
    private static void twelve(final Path root, final boolean v2) {
        final var writer = new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).v2(v2).build());
        for (var i = 0L; i < 12; i++) {
            ok(writer.write(LOCAL, location(root), ok(Table.rows("t", List.of(Map.of("id", i, "p", "p" + i % 3)),
                    SCHEMA))));
        }
    }

    /**
     * The log's files whose names start with the version's digits and hold {@code part}.
     */
    private static List<String> named(final Path root, final long version, final String part) throws IOException {
        try (Stream<Path> files = Files.list(root.resolve("_delta_log"))) {
            return files.map(path -> path.getFileName().toString()).filter(name -> name.startsWith(
                    "%020d".formatted(version)) && name.contains(part)).toList();
        }
    }

    /**
     * Deletes the commits from 0 to {@code last}, so only a checkpoint gives the table.
     */
    private static void clean(final Path root, final long last) throws IOException {
        for (var version = 0L; version <= last; version++) {
            Files.delete(root.resolve("_delta_log").resolve(Replay.name(version)));
        }
    }

    @Test
    void testAV2TableIsCreatedAndCheckpointedSo() throws IOException {
        final var root = directory.resolve("t");
        twelve(root, true);
        final var snapshot = ok(new DeltaLog(LOCAL, location(root)).snapshot(null, null));
        assertEquals(new DeltaLog.Protocol(3, 7, List.of("v2Checkpoint"), List.of("appendOnly", "invariants",
                "v2Checkpoint")), snapshot.protocol().orElseThrow());
        assertEquals("v2", snapshot.metadata().configuration().get("delta.checkpointPolicy"));
        // The checkpoint at 10 is UUID-named, and the pointer names it.
        final var checkpoints = named(root, 10, ".checkpoint.");
        assertEquals(1, checkpoints.size());
        assertTrue(checkpoints.getFirst().matches("\\d{20}\\.checkpoint\\.[0-9a-f-]{36}\\.parquet"));
        final var pointer = (Map<?, ?>) ok(JSON.parse(Files.readString(root.resolve("_delta_log/_last_checkpoint"))));
        assertEquals(Map.of("path", checkpoints.getFirst()), pointer.get("v2Checkpoint"));
        clean(root, 10);
        assertEquals(LongStream.range(0, 12).boxed().toList(), ids(read(root, null)));
    }

    @Test
    void testAV2CheckpointPutsItsFilesInSidecarsPastItsLimit() throws IOException {
        final var root = directory.resolve("t");
        twelve(root, true);
        final var log = new DeltaLog(LOCAL, location(root));
        // Twelve files, sidecars of five: three of them.
        Checkpoints.write(LOCAL, ok(location(root).child("_delta_log")), ok(log.snapshot(null, null)), 5);
        try (Stream<Path> sidecars = Files.list(root.resolve("_delta_log/_sidecars"))) {
            assertEquals(3, sidecars.count());
        }
        // Commit 11 stays, the version the newest checkpoint holds; the checkpoint at 10 goes, so only 11's sidecars
        // give the table.
        clean(root, 10);
        for (final var name : named(root, 10, ".checkpoint.")) {
            Files.delete(root.resolve("_delta_log").resolve(name));
        }
        assertEquals(LongStream.range(0, 12).boxed().toList(), ids(read(root, null)));
    }

    @Test
    void testAClassicTableIsUpgradedByAV2Write() throws IOException {
        final var root = directory.resolve("t");
        twelve(root, false);
        assertTrue(named(root, 10, ".checkpoint.parquet").contains(Checkpoints.name(10)));
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).v2(true).build()).write(LOCAL,
                location(root), ok(Table.rows("t", List.of(Map.of("id", 12L, "p", "p0")), SCHEMA))));
        final var snapshot = ok(new DeltaLog(LOCAL, location(root)).snapshot(null, null));
        assertEquals(new DeltaLog.Protocol(3, 7, List.of("v2Checkpoint"), List.of("appendOnly", "invariants",
                "v2Checkpoint")), snapshot.protocol().orElseThrow());
        assertEquals("v2", snapshot.metadata().configuration().get("delta.checkpointPolicy"));
        // Its next checkpoint is V2, and a write without the option keeps it so.
        ok(new DeltaLog(LOCAL, location(root)).checkpoint(12));
        assertEquals(1, named(root, 12, ".checkpoint.").size());
        assertTrue(named(root, 12, ".checkpoint.").getFirst().endsWith(".parquet"));
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL, location(root),
                ok(Table.rows("t", List.of(Map.of("id", 13L, "p", "p1")), SCHEMA))));
        clean(root, 12);
        assertEquals(LongStream.range(0, 14).boxed().toList(), ids(read(root, null)));
    }
}
