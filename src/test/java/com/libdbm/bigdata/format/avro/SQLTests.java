package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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
 * SQL over {@code 'x.avro'} files: the engine opens them through the format registry, so a query, a
 * projection, a filter and a join with a Parquet or CSV file read them, and their failures are the reader's.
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
        ok(new AvroWriter(AvroOptions.defaults()).write(LOCAL, at("d.avro"), ScanTests.SCHEMA,
                ScanTests.records(100)));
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

    @Test
    void testAQueryReadsAnAvroFile() {
        assertEquals(List.of(row("n", 100L, "top", 99L)), rows("SELECT COUNT(*) AS n, MAX(id) AS top FROM 'd.avro'"));
    }

    @Test
    void testAProjectionAndAFilterReadTheirColumns() {
        final var table = ok(engine.execute("SELECT name FROM 'd.avro' WHERE id >= 97 ORDER BY id"));
        assertEquals(List.of("name"), table.schema().names());
        assertEquals(List.of(row("name", "n97"), row("name", "n98"), row("name", "n99")), table.rows());
    }

    @Test
    void testAnAvroFileJoinsAParquetFile() {
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(3L, 5L), false)),
                ok(StringColumn.of("label", List.of("three", "five"), false))),
                new Schema(List.of(
                        Field.of("id", DataType.INT64, false), Field.of("label", DataType.STRING, false)))));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, at("p.parquet"), table));
        assertEquals(List.of(row("name", "n3", "label", "three"), row("name", "n5", "label", "five")),
                rows("SELECT a.name, p.label FROM 'd.avro' a JOIN 'p.parquet' p ON a.id = p.id ORDER BY a.id"));
    }

    @Test
    void testAnAvroFileJoinsACSVFile() throws IOException {
        Files.writeString(directory.resolve("c.csv"), "id,label\n7,seven\n9,nine\n");
        assertEquals(List.of(row("name", "n7", "label", "seven"), row("name", "n9", "label", "nine")),
                rows("SELECT a.name, c.label FROM 'd.avro' a JOIN 'c.csv' c ON a.id = c.id ORDER BY a.id"));
    }

    @Test
    void testAFileTheReaderRejectsIsItsErr() throws IOException {
        Files.writeString(directory.resolve("bad.avro"), "not avro");
        failsWith(engine.execute("SELECT * FROM 'bad.avro'"), Kind.CORRUPT, "Not an Avro OCF (bad magic)");
        failsWith(engine.execute("SELECT * FROM 'none.avro'"), Kind.MISSING, "none.avro");
    }

    @Test
    void testAFilterOnAColumnTheFileLacksIsInvalid() {
        // The engine's binder finds the column unknown before the scan is opened.
        failsWith(engine.execute("SELECT * FROM 'd.avro' WHERE ghost = 1"), Kind.INVALID,
                "Unknown column: ghost");
        // A frame's filter reaches the scan, which finds it unknown with parquet's message when the query runs.
        final var frame = ok(DataFrame.read(LOCAL, at("d.avro"), AvroOptions.defaults(), ScanOptions.builder()
                .filter(RowFilter.compare("ghost", FilterOp.EQ, 1L)).build()));
        ok(engine.register("g", frame));
        failsWith(engine.execute("SELECT * FROM g"), Kind.INVALID, "Unknown column(s) in filter: ghost");
    }
}
