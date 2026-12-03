package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.DeleteTests.where;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * When a mutation writes deletion vectors: a DELETE
 * marks rows in vectors only when the table's protocol has the feature or {@code delta.enableDeletionVectors} is true,
 * and is copy-on-write otherwise, the protocol left as it is; a table that turns the property off is changed by
 * copy-on-write, never upgraded; a file given a vector records {@code tightBounds: false}.
 */
@Timeout(120)
public class VectorRuleTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
            Field.of("v", DataType.STRING)));

    @TempDir
    Path directory;

    private static Table rows(final long... ids) {
        final var out = new ArrayList<Map<String, Object>>();
        for (final var id : ids) {
            out.add(row("id", id, "v", "v" + id));
        }
        return table(SCHEMA, out);
    }

    /**
     * Sets the table property {@code key} of the Delta table at {@code root} to {@code value} with a metadata commit,
     * as another engine's {@code ALTER TABLE ... SET TBLPROPERTIES} does.
     */
    static void property(final Storage storage, final Location root, final String key, final String value) {
        final var snapshot = ok(new DeltaLog(storage, root).snapshot(null, null));
        final var metadata = snapshot.metadata();
        final var configuration = new LinkedHashMap<>(metadata.configuration());
        configuration.put(key, value);
        final var action = new DeltaLog.Metadata(metadata.id(), metadata.name(), metadata.schema(),
                metadata.partitions(), configuration, metadata.created());
        final var log = ok(root.child("_delta_log"));
        ok(storage.publish(ok(log.child(String.format("%020d", snapshot.version() + 1) + ".json")),
                (Actions.write(action) + "\n").getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Turns deletion vectors on for the Delta table at {@code root} in {@code storage}. A DELETE marks rows in
     * deletion vectors only on such a table, or on one whose protocol has the
     * feature.
     */
    public static void vectors(final Storage storage, final Location root) {
        property(storage, root, "delta.enableDeletionVectors", "true");
    }

    /**
     * As {@link #vectors(Storage, Location)}, for the local table at {@code root}.
     */
    static void vectors(final Path root) {
        vectors(LOCAL, location(root));
    }

    private static List<Map<?, ?>> adds(final List<Map<?, ?>> actions) {
        return actions.stream().filter(action -> action.containsKey("add"))
                .<Map<?, ?>>map(action -> (Map<?, ?>) action.get("add")).toList();
    }

    private Path root() {
        return directory.resolve("t");
    }

    private DeltaMutations mutations() {
        return new DeltaMutations(LOCAL, location(root()), DeltaOptions.defaults());
    }

    private void property(final String key, final String value) {
        property(LOCAL, location(root()), key, value);
    }

    /**
     * The actions of the newest commit.
     */
    private List<Map<?, ?>> latest() throws IOException {
        try (Stream<Path> files = Files.list(root().resolve("_delta_log"))) {
            final var last = files.filter(file -> file.getFileName().toString().matches("\\d{20}\\.json"))
                    .sorted().toList().getLast();
            final var out = new ArrayList<Map<?, ?>>();
            for (final var line : Files.readAllLines(last, StandardCharsets.UTF_8)) {
                if (!line.isBlank()) {
                    out.add((Map<?, ?>) ok(JSON.parse(line, true)));
                }
            }
            return out;
        }
    }

    private List<Long> ids() {
        return read(root(), null).column("id").value().orElseThrow().values().stream().map(Long.class::cast).sorted()
                .toList();
    }

    private long vectorFiles() throws IOException {
        try (Stream<Path> files = Files.list(root())) {
            return files.filter(file -> file.getFileName().toString().contains("deletion_vector_")).count();
        }
    }

    @Test
    void testAFileGivenADeletionVectorRecordsLooseBounds() throws IOException {
        ok(WRITER.write(LOCAL, location(root()), rows(1, 2, 3)));
        property("delta.enableDeletionVectors", "true");
        ok(mutations().delete(where(row -> row.get("id").equals(2L)), null));
        final var add = adds(latest()).getFirst();
        assertNotNull(add.get("deletionVector"));
        final var stats = (Map<?, ?>) ok(JSON.parse((String) add.get("stats"), true));
        assertEquals(false, stats.get("tightBounds"));
        assertEquals(3L, stats.get("numRecords"));
        assertEquals(List.of(1L, 3L), ids());
    }

    @Test
    void testATableThatTurnsVectorsOffDeletesByCopyOnWrite() throws IOException {
        ok(WRITER.write(LOCAL, location(root()), rows(1, 2, 3)));
        property("delta.enableDeletionVectors", "false");
        ok(mutations().delete(where(row -> row.get("id").equals(2L)), null));
        final var actions = latest();
        assertTrue(actions.stream().noneMatch(action -> action.containsKey("protocol")));
        assertTrue(adds(actions).stream().allMatch(add -> add.get("deletionVector") == null));
        assertEquals(0, vectorFiles());
        assertEquals(List.of(1L, 3L), ids());
        final var protocol = ok(new DeltaLog(LOCAL, location(root())).snapshot(null, null)).protocol().orElseThrow();
        assertFalse(protocol.readerFeatures() != null && protocol.readerFeatures().contains("deletionVectors"));
    }

    @Test
    void testUPDATEAndMERGECopyOnWriteOnceVectorsAreOff() throws IOException {
        ok(WRITER.write(LOCAL, location(root()), rows(1, 2, 3, 4)));
        property("delta.enableDeletionVectors", "true");
        // The first DELETE upgrades the table and writes a vector.
        ok(mutations().delete(where(row -> row.get("id").equals(4L)), null));
        assertTrue(vectorFiles() > 0);
        property("delta.enableDeletionVectors", "false");
        final var before = vectorFiles();
        ok(mutations().update(where(row -> row.get("id").equals(1L)), Map.of("v", rows -> Columns.values("v",
                DataType.STRING, Collections.nCopies(rows.size(), "changed"))), null));
        assertTrue(adds(latest()).stream().allMatch(add -> add.get("deletionVector") == null));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
            ok(engine.execute("MERGE INTO '" + root() + "' AS t USING (SELECT 2 AS id, 'merged' AS v) AS s "
                    + "ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v"));
        }
        assertTrue(adds(latest()).stream().allMatch(add -> add.get("deletionVector") == null));
        assertEquals(before, vectorFiles(), "no new deletion vector is written");
        final var values = read(root(), null).rows().stream().collect(Collectors.toMap(row -> row.get("id"),
                row -> row.get("v")));
        assertEquals(Map.of(1L, "changed", 2L, "merged", 3L, "v3"), values);
    }

    @Test
    void testADELETEOnATableWithoutVectorsLeavesItsProtocol() {
        ok(WRITER.write(LOCAL, location(root()), rows(0, 1, 2, 3)));
        ok(mutations().delete(where(row -> row.get("id").equals(1L)), null));
        final var snapshot = ok(new DeltaLog(LOCAL, location(root())).snapshot(null, null));
        final var protocol = snapshot.protocol().orElseThrow();
        assertEquals(1, protocol.reader());
        assertEquals(2, protocol.writer());
        assertTrue(snapshot.files().stream().allMatch(file -> file.vector() == null));
        assertNull(snapshot.metadata().configuration().get("delta.enableDeletionVectors"));
        assertEquals(List.of(0L, 2L, 3L), ids());
    }
}
