package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Checkpoints;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.MetadataTests.patch;
import static com.libdbm.bigdata.format.delta.WriterTests.actions;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A checkpoint keeps every protocol action a reader needs, the latest {@code txn}
 * of each application, {@code domainMetadata}, the table's description and format options, a file's tags and the
 * {@code remove} tombstones within the retention; and a rewrite of {@code metaData} keeps the fields this library
 * does not model. The commits the checkpoint covers are deleted, so only the checkpoint
 * can give them. Also the retention, a removed domain, the last {@code txn} of an application, and the fields of an
 * {@code add} given a deletion vector.
 */
@Timeout(60)
class CheckpointActionsTests {

    @TempDir
    Path directory;

    private static Table row(final long id) {
        return ok(Table.rows("t", List.of(Map.of("id", id))));
    }

    private static void write(final Path root, final Table rows, final DeltaWriteMode mode) {
        ok(new DeltaWriter(DeltaOptions.builder().mode(mode).build()).write(LOCAL, location(root), rows));
    }

    private static Path commit(final Path root, final long version) {
        return root.resolve("_delta_log").resolve(Replay.name(version));
    }

    /**
     * Writes {@code lines}, each an action, as the commit at {@code version}.
     */
    private static void commit(final Path root, final long version, final List<Map<String, Object>> lines)
            throws IOException {
        Files.writeString(commit(root, version), String.join("\n", lines.stream().map(JSON::write).toList()),
                StandardCharsets.UTF_8);
    }

    /**
     * The body of the first {@code key} action of the commit at {@code version}, copied.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> first(final Path root, final long version, final String key)
            throws IOException {
        for (final var action : actions(root, version)) {
            if (action.get(key) instanceof Map<?, ?> body) {
                return new LinkedHashMap<>((Map<String, Object>) body);
            }
        }
        throw new AssertionError("no " + key + " in version " + version);
    }

    private static Map<String, Object> action(final String key, final Map<String, Object> body) {
        return Map.of(key, body);
    }

    /**
     * Appends up to {@code last}, a checkpoint at 10, and deletes the commits before it.
     */
    private static void checkpoint(final Path root, final long from, final long last) throws IOException {
        for (var i = from; i <= last; i++) {
            write(root, row(i), DeltaWriteMode.APPEND);
        }
        assertTrue(Files.exists(root.resolve("_delta_log").resolve(Checkpoints.name(10))));
        for (var v = 0L; v < 10; v++) {
            Files.delete(commit(root, v));
        }
    }

    @Test
    void testACheckpointKeepsTxnDomainsDescriptionTagsAndTombstones() throws IOException {
        final var root = directory.resolve("t");
        write(root, row(0), DeltaWriteMode.APPEND);
        // Version 1, as another engine writes it: a txn, a domain, the table's description and format options, and
        // a file with tags.
        final var metadata = first(root, 0, "metaData");
        metadata.put("description", "hello table");
        metadata.put("format", Map.of("provider", "parquet", "options", Map.of("k", "v")));
        final var add = first(root, 0, "add");
        add.put("tags", Map.of("tag", "one"));
        add.put("dataChange", false);
        final var domain = new LinkedHashMap<String, Object>();
        domain.put("domain", "delta.rowTracking");
        domain.put("configuration", "{\"rowIdHighWaterMark\":5}");
        domain.put("removed", false);
        commit(root, 1, List.of(action("txn", Map.of("appId", "app1", "version", 42L, "lastUpdated", 1L)),
                action("domainMetadata", domain), action("metaData", metadata), action("add", add)));
        // An overwrite removes the files so far (tombstones), then appends up to version 10, where a checkpoint is
        // written.
        write(root, row(1), DeltaWriteMode.OVERWRITE);
        checkpoint(root, 2, 9);
        final var snapshot = ok(new DeltaLog(LOCAL, location(root)).snapshot(null, null));
        assertEquals(42L, snapshot.transactions().get("app1").version());
        assertEquals(List.of("delta.rowTracking"), List.copyOf(snapshot.domains().keySet()));
        assertEquals("hello table", snapshot.metadata().description());
        assertEquals(Map.of("k", "v"), snapshot.metadata().options());
        assertFalse(snapshot.tombstones().isEmpty());
        assertEquals(9, snapshot.files().size());
        assertEquals(9, read(root, null).size());
    }

    @Test
    void testARewriteOfMetaDataKeepsFieldsItDoesNotModel() throws IOException {
        final var root = directory.resolve("u");
        write(root, row(0), DeltaWriteMode.APPEND);
        patch(root, metadata -> {
            metadata.put("description", "kept");
            metadata.put("extra", 7L);
            return metadata;
        });
        // An overwrite with a new schema rewrites metaData.
        write(root, ok(Table.rows("t", List.of(Map.of("id", 1L, "name", "x")))), DeltaWriteMode.OVERWRITE);
        final var metadata = first(root, 1, "metaData");
        assertEquals("kept", metadata.get("description"));
        assertEquals(7L, metadata.get("extra"));
    }

    @Nested
    class Added {

        @Test
        void testATombstonePastTheRetentionIsDropped() throws IOException {
            final var root = directory.resolve("r");
            write(root, row(0), DeltaWriteMode.APPEND);
            final var metadata = first(root, 0, "metaData");
            final var configuration = new LinkedHashMap<String, Object>();
            configuration.put("delta.deletedFileRetentionDuration", "interval 2 HOURS");
            metadata.put("configuration", configuration);
            final var now = System.currentTimeMillis();
            final var old = new LinkedHashMap<String, Object>(Map.of("path", "old.parquet", "dataChange", true,
                    "deletionTimestamp", now - 3 * 3_600_000L, "size", 5L));
            final var recent = new LinkedHashMap<String, Object>(Map.of("path", "recent.parquet", "dataChange", true,
                    "deletionTimestamp", now - 3_600_000L, "size", 6L, "extendedFileMetadata", true));
            final var none = new LinkedHashMap<String, Object>(Map.of("path", "none.parquet", "dataChange", true));
            commit(root, 1, List.of(action("metaData", metadata), action("remove", old), action("remove", recent),
                    action("remove", none)));
            checkpoint(root, 2, 10);
            final var tombstones = ok(new DeltaLog(LOCAL, location(root)).snapshot(null, null)).tombstones();
            assertEquals(List.of("recent.parquet"), tombstones.stream().map(Remove::path).toList());
            // Written back with the fields it was read with.
            assertEquals(6L, tombstones.getFirst().raw().get("size"));
            assertEquals(true, tombstones.getFirst().raw().get("extendedFileMetadata"));
        }

        @Test
        void testTheLatestTxnOfAnApplicationAndOnlyLiveDomainsAreKept() throws IOException {
            final var root = directory.resolve("d");
            write(root, row(0), DeltaWriteMode.APPEND);
            final var kept = Map.<String, Object>of("domain", "kept", "configuration", "{}", "removed", false);
            final var gone = Map.<String, Object>of("domain", "gone", "configuration", "{}", "removed", false);
            final var removed = Map.<String, Object>of("domain", "gone", "configuration", "{}", "removed", true);
            commit(root, 1, List.of(action("txn", Map.of("appId", "a", "version", 1L)), action("domainMetadata",
                    kept), action("domainMetadata", gone)));
            commit(root, 2, List.of(action("txn", Map.of("appId", "a", "version", 2L)), action("txn",
                    Map.of("appId", "b", "version", 5L)), action("domainMetadata", removed)));
            checkpoint(root, 3, 10);
            final var snapshot = ok(new DeltaLog(LOCAL, location(root)).snapshot(null, null));
            assertEquals(Map.of("a", new DeltaLog.Transaction("a", 2, null), "b", new DeltaLog.Transaction("b", 5,
                    null)), snapshot.transactions());
            assertEquals(Map.of("kept", kept), snapshot.domains());
        }

        @Test
        void testAnUnmodelledFieldIsWrittenBack() {
            final var line = "{\"add\":{\"path\":\"p\",\"partitionValues\":{},\"size\":1,\"modificationTime\":2,"
                    + "\"dataChange\":true,\"baseRowId\":7,\"tags\":{\"t\":\"1\"}}}";
            final var add = (DeltaLog.Add) Actions.parse(line).orElseThrow();
            assertEquals(Map.of("t", "1"), add.tags());
            assertEquals(7L, ok(JSON.parse(Actions.write(add), true)) instanceof Map<?, ?> json
                    && json.get("add") instanceof Map<?, ?> body ? body.get("baseRowId") : null);
            // A deletion vector keeps the fields, and the tags.
            final var vector = new DeltaLog.Vector("i", "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L", null,
                    34, 1);
            final var with = add.with(vector, "{}");
            assertEquals(Map.of("t", "1"), with.tags());
            assertEquals(7L, with.raw().get("baseRowId"));
            assertFalse(with.with(null).raw().containsKey("deletionVector"));
            // Tags made here are written though no field was read.
            assertEquals("{\"add\":{\"tags\":{\"t\":\"1\"},\"path\":\"p\",\"partitionValues\":{},\"size\":1,"
                    + "\"modificationTime\":2,\"dataChange\":true}}",
                    Actions.write(new DeltaLog.Add("p", Map.of(), 1,
                            2, true, null, null, Map.of("t", "1"), Map.of())));
        }

        @Test
        void testAFileGivenADeletionVectorKeepsItsTags() throws IOException {
            final var root = directory.resolve("v");
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0L; i < 3; i++) {
                rows.add(Map.of("id", i));
            }
            ok(new DeltaWriter(DeltaOptions.builder().build()).write(LOCAL, location(root), ok(Table.rows("t", rows))));
            final var metadata = first(root, 0, "metaData");
            metadata.put("configuration", Map.of("delta.enableDeletionVectors", "true"));
            final var add = first(root, 0, "add");
            add.put("tags", Map.of("tag", "one"));
            final var protocol = first(root, 0, "protocol");
            Files.writeString(commit(root, 0), String.join("\n", List.of(JSON.write(action("protocol", protocol)),
                    JSON.write(action("metaData", metadata)), JSON.write(action("add", add)))), StandardCharsets.UTF_8);
            ok(new DeltaMutations(LOCAL, location(root), DeltaOptions.defaults()).delete(id(value -> value == 1L),
                    null));
            final var vectored = first(root, 1, "add");
            assertTrue(vectored.containsKey("deletionVector"), vectored.toString());
            assertEquals(Map.of("tag", "one"), vectored.get("tags"));
        }

        @Test
        void testAnActionReadsTheSameFromACheckpointAsFromItsCommit() throws IOException {
            final var root = directory.resolve("s");
            for (var i = 0L; i <= 10; i++) {
                write(root, row(i), DeltaWriteMode.APPEND);
            }
            final var checkpointed = ok(new DeltaLog(LOCAL, location(root)).snapshot(null, null));
            Files.delete(root.resolve("_delta_log").resolve(Checkpoints.name(10)));
            Files.delete(root.resolve("_delta_log").resolve(Checkpoints.POINTER));
            final var committed = ok(new DeltaLog(LOCAL, location(root)).snapshot(null, null));
            // A field null in its Parquet struct is absent, as in the commit, so a rewrite writes back no nulls.
            assertEquals(committed.metadata().raw(), checkpointed.metadata().raw());
            assertEquals(committed.files().stream().map(DeltaLog.Add::raw).toList(), checkpointed.files().stream()
                    .map(DeltaLog.Add::raw).toList());
        }

        @Test
        void testAConcurrentChangeToAnUnmodelledMetadataFieldRunsAMutationAgain() {
            final var root = directory.resolve("c");
            for (var i = 0L; i < 2; i++) {
                write(root, row(i), DeltaWriteMode.APPEND);
            }
            final var calls = new AtomicInteger();
            final DeltaCoordinator coordinator = (log, build, label) -> {
                if (calls.getAndIncrement() == 0) {
                    // Another engine sets a field this library does not model; the modelled ones are unchanged.
                    final var current = ok(log.snapshot(null, null)).metadata();
                    final var body = new LinkedHashMap<>(current.raw());
                    body.put("extra", 7L);
                    final var changed = Actions.read(Map.of("metaData", body)).orElseThrow();
                    assertEquals(current, changed);
                    log.refresh();
                    ok(log.commit(ok(log.versions()).getLast() + 1, List.of(changed)));
                }
                return DeltaCoordinator.filesystem(16).commit(log, build, label);
            };
            ok(new DeltaMutations(LOCAL, location(root), DeltaOptions.builder().coordinator(coordinator).build())
                    .delete(id(value -> value == 0L), null));
            assertEquals(2, calls.get());
            assertEquals(7L, ok(new DeltaLog(LOCAL, location(root)).snapshot(null, null)).metadata().raw()
                    .get("extra"));
        }
    }
}
