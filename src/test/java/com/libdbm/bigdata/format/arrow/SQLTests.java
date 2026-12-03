package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * SQL over {@code 'x.arrow'}, {@code 'x.feather'}, {@code 'x.arrows'} and {@code 'x.ipc'} files: the engine opens
 * them through the format registry, so a query, a projection, a filter and a join with a Parquet or CSV file read
 * them in either IPC format, and their failures are the reader's.
 */
class SQLTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(LOCAL,
                Location.file(directory.toAbsolutePath().toString())))).build()));
        ok(ScanTests.writer(false).write(LOCAL, at("d.arrow"), ScanTests.rows(100)));
        ok(ScanTests.writer(false).write(LOCAL, at("d.feather"), ScanTests.rows(100)));
        ok(ScanTests.writer(true).write(LOCAL, at("d.arrows"), ScanTests.rows(100)));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Location at(final String name) {
        return Location.file(directory.resolve(name).toString());
    }

    private List<Map<String, Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows();
    }

    @ParameterizedTest
    @ValueSource(strings = {"d.arrow", "d.feather", "d.arrows"})
    void testAQueryReadsAnArrowFile(final String name) {
        assertEquals(List.of(row("n", 100L, "top", 99L)),
                rows("SELECT COUNT(*) AS n, MAX(id) AS top FROM '" + name + "'"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"d.arrow", "d.arrows"})
    void testAProjectionAndAFilterReadTheirColumns(final String name) {
        final var table = ok(engine.execute("SELECT name FROM '" + name + "' WHERE id >= 97 ORDER BY id"));
        assertEquals(List.of("name"), table.schema().names());
        assertEquals(List.of(row("name", "n97"), row("name", "n98"), row("name", "n99")), table.rows());
    }

    /**
     * SQL reads an Arrow stream under each of its names, {@code .ipc} included.
     */
    @ParameterizedTest(name = "SQL reads a stream named {0}")
    @ValueSource(strings = {"s.arrows", "s.arrow", "s.ipc"})
    void testSQLReadsAStreamNamed(final String name) {
        ok(ScanTests.writer(true).write(LOCAL, at(name), ScanTests.rows(250)));
        final var row = ok(engine.execute("SELECT count(*) AS n, sum(id) AS s FROM '" + name + "'")).rows()
                .getFirst();
        assertEquals(250L, row.get("n"));
        assertEquals(String.valueOf(249 * 250 / 2), String.valueOf(row.get("s")));
    }

    @Test
    void testEveryCoreTypeReadsThroughSQL() {
        final var table = ScanTests.types();
        ok(ScanTests.writer(false).write(LOCAL, at("types.arrow"), table));
        ok(ScanTests.writer(true).write(LOCAL, at("types.arrows"), table));
        ScanTests.same(table, ok(engine.execute("SELECT * FROM 'types.arrow'")));
        ScanTests.same(table, ok(engine.execute("SELECT * FROM 'types.arrows'")));
    }

    @Test
    void testAFileAndAStreamJoin() {
        assertEquals(List.of(row("n", 100L)),
                rows("SELECT COUNT(*) AS n FROM 'd.arrow' a JOIN 'd.arrows' s ON a.id = s.id AND a.name = s.name"));
    }

    @Test
    void testAnArrowFileJoinsAParquetFile() {
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(3L, 5L), false)),
                ok(StringColumn.of("label", List.of("three", "five"), false))),
                new Schema(List.of(
                        Field.of("id", DataType.INT64, false), Field.of("label", DataType.STRING, false)))));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at("p.parquet"), table));
        assertEquals(List.of(row("name", "n3", "label", "three"), row("name", "n5", "label", "five")),
                rows("SELECT a.name, p.label FROM 'd.arrow' a JOIN 'p.parquet' p ON a.id = p.id ORDER BY a.id"));
    }

    @Test
    void testAnArrowStreamJoinsACSVFile() throws IOException {
        Files.writeString(directory.resolve("c.csv"), "id,label\n7,seven\n9,nine\n");
        assertEquals(List.of(row("name", "n7", "label", "seven"), row("name", "n9", "label", "nine")),
                rows("SELECT a.name, c.label FROM 'd.arrows' a JOIN 'c.csv' c ON a.id = c.id ORDER BY a.id"));
    }

    @Test
    void testAFileTheReaderRejectsIsItsErr() throws IOException {
        // Data without the file magic is read as a stream, whose first message must be framed.
        Files.writeString(directory.resolve("bad.arrow"), "not arrow at all");
        failsWith(engine.execute("SELECT * FROM 'bad.arrow'"), Kind.CORRUPT);
        failsWith(engine.execute("SELECT * FROM 'none.arrow'"), Kind.MISSING, "none.arrow");
    }

    @Test
    void testAFilterOnAColumnTheFileLacksIsInvalid() {
        // The engine's binder finds the column unknown before the scan is opened.
        failsWith(engine.execute("SELECT * FROM 'd.arrow' WHERE ghost = 1"), Kind.INVALID, "Unknown column: ghost");
    }
}
