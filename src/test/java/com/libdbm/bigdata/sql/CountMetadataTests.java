package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaMutations;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriteMode;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.iceberg.Tables;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code COUNT(*)} with no filter over a Parquet file, a Delta table or an Iceberg table is answered from metadata,
 * reading no column data (the data is made unreadable to prove it), honoring Delta deletion vectors and reading the
 * rows when Iceberg deletes apply. Then the EXPLAIN step word for word, a {@code FILTER} clause read, and a file
 * corrupt when it is counted named in the failure as a file scan names it.
 */
@Timeout(60)
class CountMetadataTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
            Field.of("name", DataType.STRING)));

    @TempDir
    Path directory;

    private SQLEngine engine;

    private static Table rows(final LongStream ids) {
        final var rows = new ArrayList<Map<String, Object>>();
        ids.forEach(id -> {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", id);
            row.put("name", "n" + id);
            rows.add(row);
        });
        return ok(Table.rows("t", rows, SCHEMA));
    }

    /**
     * The data files under {@code root} (not the logs), each made unreadable.
     */
    private static void spoil(final Path root) {
        try (Stream<Path> files = Files.walk(root)) {
            for (final var file : files.filter(Files::isRegularFile).toList()) {
                final var inside = file.toString().substring(root.toString().length());
                if (!file.toString().endsWith(".parquet") || inside.contains("_delta_log")
                        || inside.contains("/metadata/")) {
                    continue;
                }
                Files.delete(file);
            }
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private long count(final String path, final String tail) {
        final var table = ok(engine.execute("SELECT COUNT(*) AS c FROM '" + path + "'" + tail));
        return (Long) table.column("c").value().orElseThrow().values().getFirst();
    }

    private long count(final String path) {
        return count(path, "");
    }

    private String explain(final String sql) {
        return ok(engine.execute("EXPLAIN " + sql)).rows().stream()
                .map(row -> row.values().stream().map(String::valueOf).collect(Collectors.joining(" ")))
                .collect(Collectors.joining("\n"));
    }

    private void parquet(final Path path) {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path.toString()),
                rows(LongStream.range(0, 5000))));
    }

    @Test
    void testAParquetCountReadsOnlyTheFooter() throws IOException {
        final var file = directory.resolve("t.parquet");
        final var path = file.toString();
        parquet(file);
        assertTrue(explain("SELECT COUNT(*) AS c FROM '" + path + "'").contains("from metadata"));
        // Column data overwritten past the magic, the footer kept.
        final var bytes = Files.readAllBytes(file);
        final var footer = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        for (var i = 4; i < bytes.length - 8 - footer; i++) {
            bytes[i] = (byte) 0xFF;
        }
        Files.write(file, bytes);
        assertEquals(5000, count(path));
        final var both = ok(engine.execute("SELECT COUNT(*) AS a, COUNT(*) AS b FROM '" + path + "'"));
        assertEquals(List.of(Map.of("a", 5000L, "b", 5000L)), both.rows());
        err(engine.execute("SELECT SUM(id) AS s FROM '" + path + "'"));
        err(engine.execute("SELECT COUNT(id) AS c FROM '" + path + "'"));
    }

    @Test
    void testACountOverAViewOrDerivedTableOfTheFileReadsTheFooter() {
        final var file = directory.resolve("t.parquet");
        final var path = file.toString();
        parquet(file);
        ok(engine.execute("CREATE VIEW v AS SELECT * FROM '" + path + "'"));
        ok(engine.execute("CREATE VIEW w AS SELECT name, id FROM '" + path + "'"));
        ok(engine.execute("CREATE VIEW f AS SELECT * FROM '" + path + "' WHERE id > 9"));
        ok(engine.execute("CREATE VIEW e AS SELECT id + 1 AS x FROM '" + path + "'"));
        for (final var sql : List.of("SELECT COUNT(*) AS c FROM v", "SELECT COUNT(*) AS c FROM w",
                "SELECT COUNT(*) AS c FROM (SELECT id FROM '" + path + "') q")) {
            assertTrue(explain(sql).contains("from metadata"), sql);
            final var table = ok(engine.execute(sql));
            assertEquals(List.of(5000L), table.column("c").value().orElseThrow().values(), sql);
        }
        // A filter or a computed column is read.
        for (final var entry : List.of(Map.entry("SELECT COUNT(*) AS c FROM f", 4990L),
                Map.entry("SELECT COUNT(*) AS c FROM e", 5000L))) {
            final var sql = entry.getKey();
            assertFalse(explain(sql).contains("from metadata"), sql);
            final var table = ok(engine.execute(sql));
            assertEquals(List.of(entry.getValue()), table.column("c").value().orElseThrow().values(), sql);
        }
    }

    @Test
    void testADeltaCountHonorsDeletionVectorsReadingNoData() {
        final var root = directory.resolve("delta");
        final var at = Location.file(root.toString());
        final var append = new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.APPEND).build());
        for (var c = 0; c < 3; c++) {
            ok(append.write(LOCAL, at, rows(LongStream.range(c * 100L, c * 100L + 100))));
        }
        ok(new DeltaMutations(LOCAL, at, DeltaOptions.defaults()).delete(batch -> {
            final var answers = new ArrayList<Boolean>(batch.size());
            for (var i = 0; i < batch.size(); i++) {
                answers.add((Long) batch.row(i).get("id") % 10 == 0);
            }
            return BoolColumn.of("where", answers);
        }, null));
        final var path = root.toString();
        assertEquals(270, count(path));
        assertEquals(45, count(path, " WHERE id < 50"));
        spoil(root);
        assertEquals(270, count(path));
        err(engine.execute("SELECT COUNT(*) AS c FROM '" + path + "' WHERE id < 50"));
    }

    @Test
    void testADeltaFileWithoutACountIsRead() throws IOException {
        final var root = directory.resolve("delta");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(root.toString()),
                rows(LongStream.of(1, 2, 3))));
        final var log = root.resolve("_delta_log").resolve("0".repeat(20) + ".json");
        Files.writeString(log, Files.readString(log).replaceAll(",\"stats\":\"(\\\\\"|[^\"])*\"", ""));
        assertFalse(Files.readString(log).contains("numRecords"));
        final var path = root.toString();
        assertEquals(3, count(path));
        spoil(root);
        err(engine.execute("SELECT COUNT(*) AS c FROM '" + path + "'"));
    }

    @Test
    void testAnIcebergCountReadsTheManifestsOrTheRowsWhenDeletesApply() {
        final var root = directory.resolve("iceberg");
        final var writer = new IcebergWriter(IcebergOptions.defaults());
        ok(writer.write(LOCAL, Location.file(root.toString()), rows(LongStream.range(0, 40))));
        ok(writer.write(LOCAL, Location.file(root.toString()), rows(LongStream.range(40, 60))));
        assertEquals(60, count(root.toString()));
        Tables.properties(root, Map.of("write.delete.mode", "merge-on-read"));
        ok(engine.execute("DELETE FROM '" + root + "' WHERE id < 5"));
        // A position delete applies: the rows are read and counted.
        assertEquals(55, count(root.toString()));
        final var copy = directory.resolve("plain");
        ok(writer.write(LOCAL, Location.file(copy.toString()), rows(LongStream.range(0, 7))));
        spoil(copy);
        assertEquals(7, count(copy.toString()));
    }

    /**
     * The EXPLAIN step word for word, the fallback not shown.
     */
    @Test
    void testTheCountStepIsNamed() {
        final var file = directory.resolve("t.parquet");
        parquet(file);
        final var steps = explain("SELECT COUNT(*) AS c FROM '" + file + "'").lines().toList();
        assertEquals("physical   Count '" + file + "' from metadata (estimated 1 rows)", steps.getLast());
    }

    /**
     * A count with a {@code FILTER} clause is counted from the rows.
     */
    @Test
    void testACountWithAFilterClauseIsRead() {
        final var file = directory.resolve("t.parquet");
        parquet(file);
        final var sql = "SELECT COUNT(*) FILTER (WHERE id > 9) AS c FROM '" + file + "'";
        assertFalse(explain(sql).contains("from metadata"), sql);
        assertEquals(List.of(4990L), ok(engine.execute(sql)).column("c").value().orElseThrow().values());
    }

    /**
     * A file corrupt by the time it is counted is named in the failure.
     */
    @Test
    void testACorruptFileIsNamedInTheFailure() throws IOException {
        final var file = directory.resolve("t.parquet");
        parquet(file);
        ok(engine.register("t", Location.file(file.toString())));
        Files.write(file, new byte[]{'P', 'A', 'R', '1', 0, 0, 0, 0, 'P', 'A', 'R', '1'});
        final var error = failsWith(engine.execute("SELECT COUNT(*) AS c FROM t"), Kind.CORRUPT);
        assertTrue(error.message().startsWith("Failed to read " + file + ": "), error.message());
    }
}
