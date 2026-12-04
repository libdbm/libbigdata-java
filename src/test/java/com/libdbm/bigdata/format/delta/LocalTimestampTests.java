package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.TimestampType;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.format.delta.DeleteTests.where;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A TIMESTAMP field marked {@link ParquetWriter#LOCAL} is a {@code timestamp_ntz} column: the schema declares it so,
 * the protocol lists {@code timestampNtz} as a reader and a writer feature at versions 3 and 7, its data files hold it
 * not adjusted to UTC, and it reads back marked, where an unmarked TIMESTAMP is a {@code timestamp} and reads back
 * unmarked. An append follows the table's columns, an overwrite that adds one lists the feature, a DELETE keeps it,
 * and delta-rs reads the table.
 */
@Timeout(300)
class LocalTimestampTests {

    private static final Map<String, Object> MARK = Map.of(ParquetWriter.LOCAL, true);

    private static final Instant AT = Instant.parse("2026-03-08T01:30:00.000001Z");

    @TempDir
    Path directory;

    private static Schema schema(final boolean wall, final boolean utc) {
        final var local = Field.of("wall", DataType.TIMESTAMP);
        final var adjusted = Field.of("utc", DataType.TIMESTAMP);
        return new Schema(List.of(Field.of("id", DataType.INT64), wall ? local.withMetadata(MARK) : local,
                utc ? adjusted.withMetadata(MARK) : adjusted));
    }

    private static Table rows(final Schema schema, final long... ids) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var id : ids) {
            final var row = new HashMap<String, Object>();
            row.put("id", id);
            row.put("wall", AT.plusSeconds(id));
            row.put("utc", AT.plusSeconds(id));
            rows.add(row);
        }
        return ok(Table.rows("t", rows, schema));
    }

    private static void write(final Path root, final Table rows, final DeltaWriteMode mode) {
        ok(new DeltaWriter(DeltaOptions.builder().mode(mode).build()).write(LOCAL, location(root), rows));
    }

    /**
     * The actions of commit {@code version}.
     */
    private static List<Map<?, ?>> commit(final Path root, final long version) throws IOException {
        final var out = new ArrayList<Map<?, ?>>();
        for (final var line : Files.readAllLines(root.resolve("_delta_log").resolve(String.format("%020d.json",
                version)), StandardCharsets.UTF_8)) {
            if (!line.isBlank()) {
                out.add((Map<?, ?>) ok(JSON.parse(line, true)));
            }
        }
        return out;
    }

    private static Map<?, ?> action(final List<Map<?, ?>> actions, final String kind) {
        return actions.stream().filter(action -> action.containsKey(kind)).map(action -> (Map<?, ?>) action.get(kind))
                .findFirst().orElseThrow();
    }

    /**
     * Each field of the schema commit {@code version} declares, by name.
     */
    private static Map<String, Map<?, ?>> fields(final Path root, final long version) throws IOException {
        final var text = (String) action(commit(root, version), "metaData").get("schemaString");
        final var out = new HashMap<String, Map<?, ?>>();
        for (final var field : (List<?>) ((Map<?, ?>) ok(JSON.parse(text, true))).get("fields")) {
            out.put((String) ((Map<?, ?>) field).get("name"), (Map<?, ?>) field);
        }
        return out;
    }

    /**
     * Whether each timestamp column of each data file under {@code root} is adjusted to UTC, by file name.
     */
    private static Map<String, Map<String, Boolean>> adjusted(final Path root) throws IOException {
        final var out = new HashMap<String, Map<String, Boolean>>();
        try (Stream<Path> files = Files.list(root)) {
            for (final var file : files.filter(file -> file.toString().endsWith(".parquet")).toList()) {
                final var footer = ok(Footer.read(LOCAL, Location.file(file.toString())));
                final var columns = new HashMap<String, Boolean>();
                for (final var element : footer.schema()) {
                    if (element.logical() instanceof TimestampType timestamp) {
                        columns.put(element.name(), timestamp.utc());
                    }
                }
                out.put(file.getFileName().toString(), columns);
            }
        }
        return out;
    }

    private static Object mark(final Table table, final String name) {
        return table.schema().field(name).orElseThrow().metadata().get(ParquetWriter.LOCAL);
    }

    private static boolean available(final String... command) {
        try {
            return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(Redirect.DISCARD).start()
                    .waitFor() == 0;
        } catch (final IOException error) {
            return false;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @Test
    void testALocalTimestampIsATimestampNtzColumnAndReadsBackMarked() throws IOException {
        final var root = directory.resolve("t");
        final var table = rows(schema(true, false), 1, 2, 3);
        write(root, table, DeltaWriteMode.APPEND);
        final var fields = fields(root, 0);
        assertEquals("timestamp_ntz", fields.get("wall").get("type"));
        assertEquals("timestamp", fields.get("utc").get("type"));
        assertEquals(Map.of(), fields.get("wall").get("metadata"));
        final var protocol = action(commit(root, 0), "protocol");
        assertEquals(3L, ((Number) protocol.get("minReaderVersion")).longValue());
        assertEquals(7L, ((Number) protocol.get("minWriterVersion")).longValue());
        assertEquals(List.of("timestampNtz"), protocol.get("readerFeatures"));
        assertEquals(List.of("appendOnly", "invariants", "timestampNtz"), protocol.get("writerFeatures"));
        for (final var columns : adjusted(root).values()) {
            assertEquals(Map.of("wall", false, "utc", true), columns);
        }
        final var read = read(root, null);
        assertEquals(true, mark(read, "wall"));
        assertNull(mark(read, "utc"));
        assertEquals(table.rows(), read.rows());
    }

    @Test
    void testATableWithNoLocalTimestampStaysAtProtocolOneTwo() throws IOException {
        final var root = directory.resolve("t");
        write(root, rows(schema(false, false), 1), DeltaWriteMode.APPEND);
        final var protocol = action(commit(root, 0), "protocol");
        assertEquals(1L, ((Number) protocol.get("minReaderVersion")).longValue());
        assertEquals(2L, ((Number) protocol.get("minWriterVersion")).longValue());
        assertNull(mark(read(root, null), "wall"));
    }

    @Test
    void testAnAppendFollowsTheTablesColumns() throws IOException {
        final var root = directory.resolve("t");
        write(root, rows(schema(true, false), 1), DeltaWriteMode.APPEND);
        // The rows' marks are the other way about: each column is written as the table declares it.
        write(root, rows(schema(false, true), 2), DeltaWriteMode.APPEND);
        final var files = adjusted(root);
        assertEquals(2, files.size());
        for (final var columns : files.values()) {
            assertEquals(Map.of("wall", false, "utc", true), columns);
        }
        // The append changes no schema.
        assertTrue(commit(root, 1).stream().noneMatch(action -> action.containsKey("metaData")));
        final var read = read(root, null);
        assertEquals(true, mark(read, "wall"));
        assertNull(mark(read, "utc"));
        assertEquals(rows(schema(true, false), 1, 2).rows(), read.rows());
    }

    @Test
    void testAnOverwriteThatAddsALocalTimestampListsTheFeature() throws IOException {
        final var root = directory.resolve("t");
        write(root, rows(schema(false, false), 1), DeltaWriteMode.APPEND);
        write(root, rows(schema(true, false), 2), DeltaWriteMode.OVERWRITE);
        final var protocol = action(commit(root, 1), "protocol");
        assertEquals(List.of("timestampNtz"), protocol.get("readerFeatures"));
        assertEquals(List.of("appendOnly", "invariants", "timestampNtz"), protocol.get("writerFeatures"));
        assertEquals("timestamp_ntz", fields(root, 1).get("wall").get("type"));
        // Another overwrite of the same schema leaves the protocol as it is.
        write(root, rows(schema(true, false), 3), DeltaWriteMode.OVERWRITE);
        assertTrue(commit(root, 2).stream().noneMatch(action -> action.containsKey("protocol")));
        assertEquals(true, mark(read(root, null), "wall"));
    }

    @Test
    void testADeleteKeepsTheTimestampNtzFeatureAndColumn() throws IOException {
        final var root = directory.resolve("t");
        write(root, rows(schema(true, false), 1, 2, 3), DeltaWriteMode.APPEND);
        // Copy-on-write: the file of the rows kept is written again, its column still local.
        final var mutations = new DeltaMutations(LOCAL, location(root), DeltaOptions.defaults());
        ok(mutations.delete(where(row -> row.get("id").equals(1L)), null));
        for (final var columns : adjusted(root).values()) {
            assertEquals(Map.of("wall", false, "utc", true), columns);
        }
        // With deletion vectors: the protocol lists them besides timestampNtz.
        VectorRuleTests.vectors(root);
        ok(mutations.delete(where(row -> row.get("id").equals(2L)), null));
        final var protocol = action(commit(root, 3), "protocol");
        assertEquals(List.of("timestampNtz", "deletionVectors"), protocol.get("readerFeatures"));
        assertEquals(List.of("appendOnly", "invariants", "timestampNtz", "deletionVectors"),
                protocol.get("writerFeatures"));
        final var read = read(root, null);
        assertEquals(true, mark(read, "wall"));
        assertEquals(rows(schema(true, false), 3).rows(), read.rows());
    }

    @Test
    void testDeltaRsReadsTheTable() {
        assumeTrue(available("python3", "-I", "-c", "import deltalake"), "deltalake not available");
        final var root = directory.resolve("t");
        write(root, rows(schema(true, false), 1), DeltaWriteMode.APPEND);
        final var script = "import sys, json\n"
                + "from deltalake import DeltaTable\n"
                + "t = DeltaTable(sys.argv[1])\n"
                + "print([f['type'] for f in json.loads(t.schema().to_json())['fields']])\n"
                + "r = t.to_pyarrow_table().to_pylist()[0]\n"
                + "print(r['wall'].isoformat(), r['utc'].isoformat())";
        assertEquals(List.of("['long', 'timestamp_ntz', 'timestamp']",
                "2026-03-08T01:30:01.000001 2026-03-08T01:30:01.000001+00:00"),
                InteropTests.python(script, root.toString()));
    }
}
