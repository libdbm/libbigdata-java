package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A directory that no table format holds, read in SQL as one table through the dataset reader: its files' rows
 * together, its {@code key=value} directories as columns, and a table below it refused.
 */
class DirectoryTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(LOCAL,
                Location.file(directory.toAbsolutePath().toString())))).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Path write(final String name, final String text) throws IOException {
        final var path = directory.resolve(name);
        Files.createDirectories(path.getParent());
        return Files.writeString(path, text);
    }

    private long count(final String sql) {
        return (Long) ok(engine.execute(sql)).rows().getFirst().get("n");
    }

    private static Table table(final long... values) {
        return ok(Table.rows("t", Arrays.stream(values).mapToObj(value -> Map.<String, Object>of("v",
                value)).toList(), new Schema(List.of(Field.of("v", DataType.INT64, false)))));
    }

    private void parquet(final String name, final long... values) {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(directory.resolve(name)
                .toAbsolutePath().toString()), table(values)));
    }

    @Test
    void testADirectoryOfCSVFilesIsOneTable() throws IOException {
        write("events/a.csv", "id\n1\n2\n");
        write("events/b.csv", "id\n3\n");
        write("events/c.csv", "id\n4\n5\n6\n");
        assertEquals(6L, count("SELECT COUNT(*) AS n FROM 'events'"));
        assertEquals(6L, count("SELECT COUNT(*) AS n FROM 'events/'"));
        assertEquals(21L, count("SELECT CAST(SUM(id) AS BIGINT) AS n FROM 'events'"));
    }

    @Test
    void testHivePartitionsAreColumns() {
        parquet("sales/year=2024/a.parquet", 1, 2);
        parquet("sales/year=2025/b.parquet", 3, 4, 5);
        assertEquals(5L, count("SELECT COUNT(*) AS n FROM 'sales'"));
        assertEquals(3L, count("SELECT COUNT(*) AS n FROM 'sales' WHERE year = 2025"));
        assertEquals(12L, count("SELECT CAST(SUM(v) AS BIGINT) AS n FROM 'sales' WHERE year = 2025"));
    }

    @Test
    void testConflictingColumnTypesFail() throws IOException {
        write("mixed/a.csv", "id\n1\n");
        write("mixed/b.json", "[{\"id\": true}]");
        failsWith(engine.execute("SELECT * FROM 'mixed'"), Kind.SCHEMA, "Incompatible types for column \"id\"");
    }

    @Test
    void testATableBelowTheDirectoryIsRefused() throws IOException {
        write("outer/a.csv", "id,name,p\n1,a,1\n");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("outer/inner")
                .toAbsolutePath().toString()), DMLTests.rows(1, 2)));
        failsWith(engine.execute("SELECT * FROM 'outer'"), Kind.UNSUPPORTED, "holds the table");
    }

    @Test
    void testATableRootIsStillReadAsTheTable() {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("delta")
                .toAbsolutePath().toString()), DMLTests.rows(1, 2, 3)));
        assertEquals(3L, count("SELECT COUNT(*) AS n FROM 'delta'"));
    }

    @Test
    void testAMissingPathKeepsItsError() {
        failsWith(engine.execute("SELECT * FROM 'nowhere'"), Kind.UNSUPPORTED, "Unsupported file extension: none");
    }

    @Test
    void testADirectoryIsAMergeSource() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("target")
                .toAbsolutePath().toString()), DMLTests.rows(1)));
        write("updates/a.csv", "id,name,p\n2,b,0\n");
        write("updates/b.csv", "id,name,p\n3,c,0\n");
        ok(engine.execute("MERGE INTO 'target' t USING 'updates' s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"));
        assertEquals(3L, count("SELECT COUNT(*) AS n FROM 'target'"));
    }

    @Test
    void testAPrefixOnAMemoryStorageIsOneTable() {
        final var storage = new MemoryStorage();
        final var root = ok(Location.parse("mem://store/root"));
        ok(storage.publish(ok(Location.parse("mem://store/root/logs/a.csv")), "id\n1\n2\n"
                .getBytes(StandardCharsets.UTF_8)));
        ok(storage.publish(ok(Location.parse("mem://store/root/logs/b.csv")), "id\n3\n"
                .getBytes(StandardCharsets.UTF_8)));
        try (var memory = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                .build()))) {
            assertEquals(3L, (Long) ok(memory.execute("SELECT COUNT(*) AS n FROM 'logs'")).rows().getFirst()
                    .get("n"));
            ok(memory.register("logs", ok(Location.parse("logs"))));
            assertEquals(3L, (Long) ok(memory.execute("SELECT COUNT(*) AS n FROM logs")).rows().getFirst()
                    .get("n"));
        }
    }

    // SQLEngine.register

    @Test
    void testARegisteredDirectoryKeepsTheListingItWasRegisteredWith() throws IOException {
        write("events/a.csv", "id\n1\n2\n");
        ok(engine.register("events", Location.file("events")));
        assertEquals(2L, count("SELECT COUNT(*) AS n FROM events"));
        write("events/b.csv", "id\n3\n");
        // The registered table keeps its listing; a path in SQL lists again.
        assertEquals(2L, count("SELECT COUNT(*) AS n FROM events"));
        assertEquals(3L, count("SELECT COUNT(*) AS n FROM 'events'"));
        ok(engine.register("events", Location.file("events")));
        assertEquals(3L, count("SELECT COUNT(*) AS n FROM events"));
    }

    @Test
    void testAnEmptyDirectoryRegistersAnEmptyTable() throws IOException {
        Files.createDirectories(directory.resolve("empty"));
        ok(engine.register("empty", Location.file("empty")));
        assertEquals(0L, count("SELECT COUNT(*) AS n FROM empty"));
    }

    @Test
    void testRegisteringAMissingPathIsStillNotFound() {
        failsWith(engine.register("nowhere", Location.file("nowhere")), Kind.MISSING, "File not found: nowhere");
    }

    // Row-level writes

    @Test
    void testRowLevelWritesToADirectoryOfFilesAreRefused() throws IOException {
        write("loose/a.csv", "id,name,p\n1,a,1\n");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("source")
                .toAbsolutePath().toString()), DMLTests.rows(2)));
        for (final var sql : List.of("INSERT INTO 'loose' VALUES (2, 'b', 2)", "UPDATE 'loose' SET p = 0",
                "DELETE FROM 'loose' WHERE id = 1", "MERGE INTO 'loose' t USING 'source' s ON t.id = s.id "
                        + "WHEN NOT MATCHED THEN INSERT *")) {
            failsWith(engine.execute(sql), Kind.MISSING, "Not a Delta table (no _delta_log)");
        }
        try (var listed = Files.list(directory.resolve("loose"))) {
            assertEquals(List.of("a.csv"), listed.map(path -> path.getFileName().toString()).toList());
        }
    }

    @Test
    void testInsertingIntoAnEmptyDirectoryKeepsItsError() throws IOException {
        Files.createDirectories(directory.resolve("empty"));
        failsWith(engine.execute("INSERT INTO 'empty' VALUES (1, 'a', 1)"), Kind.MISSING,
                "Not a Delta table (no _delta_log)");
    }

    // Creating a table on INSERT, with EngineOptions.create

    private SQLEngine creating() {
        return ok(SQLEngine.open(EngineOptions.builder().readOnly(false).create(true).mounts(List.of(new Mount(LOCAL,
                Location.file(directory.toAbsolutePath().toString())))).build()));
    }

    @Test
    void testInsertCreatesATableAtAMissingPath() {
        try (var creating = creating()) {
            ok(creating.execute("INSERT INTO 'fresh' VALUES (1, 'a'), (2, 'b')"));
            final var table = ok(creating.execute("SELECT * FROM 'fresh' ORDER BY column1"));
            assertEquals(List.of("column1", "column2"), table.schema().names());
            assertEquals(List.of(Map.of("column1", 1L, "column2", "a"), Map.of("column1", 2L, "column2", "b")),
                    table.rows());
        }
        assertTrue(Files.isDirectory(directory.resolve("fresh/_delta_log")));
    }

    @Test
    void testInsertCreatesATableInAnEmptyDirectoryWithTheNamedColumns() throws IOException {
        Files.createDirectories(directory.resolve("empty"));
        write("source.csv", "a,b\n1,x\n2,y\n");
        try (var creating = creating()) {
            ok(creating.execute("INSERT INTO 'empty' (id, name) SELECT a, b FROM 'source.csv'"));
            final var table = ok(creating.execute("SELECT * FROM 'empty' ORDER BY id"));
            assertEquals(List.of("id", "name"), table.schema().names());
            assertEquals(2, table.size());
            ok(creating.execute("INSERT INTO 'empty' VALUES (3, 'z')"));
            assertEquals(3L, (Long) ok(creating.execute("SELECT COUNT(*) AS n FROM 'empty'")).rows().getFirst()
                    .get("n"));
        }
    }

    @Test
    void testInsertTakesTheQuerysNamesWithoutAColumnList() throws IOException {
        write("source.csv", "a,b\n1,x\n");
        try (var creating = creating()) {
            ok(creating.execute("INSERT INTO 'copy' SELECT a, b FROM 'source.csv'"));
            assertEquals(List.of("a", "b"), ok(creating.execute("SELECT * FROM 'copy'")).schema().names());
        }
    }

    @Test
    void testInsertDoesNotCreateInADirectoryOfFiles() throws IOException {
        write("loose/a.csv", "id\n1\n");
        try (var creating = creating()) {
            failsWith(creating.execute("INSERT INTO 'loose' VALUES (2)"), Kind.UNSUPPORTED,
                    "holds files that no table format holds");
        }
        try (var listed = Files.list(directory.resolve("loose"))) {
            assertEquals(List.of("a.csv"), listed.map(path -> path.getFileName().toString()).toList());
        }
    }

    @Test
    void testWithoutTheFlagInsertStillRefusesToCreate() {
        failsWith(engine.execute("INSERT INTO 'fresh' VALUES (1)"), Kind.MISSING, "Not a Delta table (no _delta_log)");
        assertFalse(Files.exists(directory.resolve("fresh")));
    }

    @Test
    void testTheFlagSurvivesToBuilder() {
        assertTrue(EngineOptions.builder().create(true).build().toBuilder().build().create());
        assertFalse(EngineOptions.builder().build().create());
    }

    // CREATE TABLE 'path' AS

    @Test
    void testCreateTableAsMakesATableAtAMissingPath() throws IOException {
        write("source.csv", "a,b\n1,x\n2,y\n");
        ok(engine.execute("CREATE TABLE 'made' AS SELECT a AS id, b AS name FROM 'source.csv'"));
        assertTrue(Files.isDirectory(directory.resolve("made/_delta_log")));
        final var table = ok(engine.execute("SELECT * FROM 'made' ORDER BY id"));
        assertEquals(List.of("id", "name"), table.schema().names());
        assertEquals(2, table.size());
        // The path names no registered table.
        failsWith(engine.execute("SELECT * FROM made"), Kind.MISSING);
    }

    @Test
    void testCreateTableAsValuesFillsAnEmptyDirectory() throws IOException {
        Files.createDirectories(directory.resolve("empty"));
        ok(engine.execute("CREATE TABLE 'empty' AS VALUES (1, 'a')"));
        assertEquals(1L, count("SELECT COUNT(*) AS n FROM 'empty'"));
    }

    @Test
    void testCreateTableAsOverAnExistingTable() {
        ok(engine.execute("CREATE TABLE 'made' AS VALUES (1)"));
        failsWith(engine.execute("CREATE TABLE 'made' AS VALUES (2)"), Kind.INVALID, "A table already exists at ");
        ok(engine.execute("CREATE TABLE IF NOT EXISTS 'made' AS VALUES (2)"));
        assertEquals(1L, count("SELECT COUNT(*) AS n FROM 'made'"));
    }

    @Test
    void testCreateTableOnAPathRefusesWhatItDoesNotSupport() throws IOException {
        write("loose/a.csv", "id\n1\n");
        failsWith(engine.execute("CREATE TABLE 'loose' AS VALUES (1)"), Kind.UNSUPPORTED,
                "holds files that no table format holds");
        failsWith(engine.execute("CREATE OR REPLACE TABLE 'other' AS VALUES (1)"), Kind.UNSUPPORTED, "OR REPLACE");
        failsWith(engine.execute("CREATE TABLE 'other' (id INT)"), Kind.UNSUPPORTED, "AS query");
        assertFalse(Files.exists(directory.resolve("other")));
        try (var reader = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(LOCAL,
                Location.file(directory.toAbsolutePath().toString())))).build()))) {
            failsWith(reader.execute("CREATE TABLE 'other' AS VALUES (1)"), Kind.DENIED, "read-only");
        }
        assertFalse(Files.exists(directory.resolve("other")));
    }

    @Test
    void testADoubleQuotedNameStillCreatesAnInMemoryTable() {
        ok(engine.execute("CREATE TABLE \"named\" AS VALUES (1)"));
        assertEquals(1L, count("SELECT COUNT(*) AS n FROM `named`"));
        assertFalse(Files.exists(directory.resolve("named")));
    }

    // Globs

    @Test
    void testAGlobReadsOnlyItsMatches() throws IOException {
        write("logs/a.csv", "id\n1\n");
        write("logs/b.csv", "id\n2\n");
        write("logs/c.json", "[{\"id\": 3}]");
        write("logs/deep/d.csv", "id\n4\n");
        assertEquals(2L, count("SELECT COUNT(*) AS n FROM 'logs/*.csv'"));
        assertEquals(3L, count("SELECT COUNT(*) AS n FROM 'logs/**/*.csv'"));
        assertEquals(1L, count("SELECT COUNT(*) AS n FROM 'logs/?.json'"));
        ok(engine.register("logs", Location.file("logs/*.csv")));
        assertEquals(2L, count("SELECT COUNT(*) AS n FROM logs"));
    }

    @Test
    void testAGlobHoldingDotDotIsDenied() throws IOException {
        write("logs/a.csv", "id\n1\n");
        for (final var path : List.of("../*.csv", "logs/../../*.csv", "logs/../logs/*.csv", "*/../logs/*.csv")) {
            failsWith(engine.execute("SELECT * FROM '" + path + "'"), Kind.DENIED, "Access denied");
        }
        // A Location is normalized when it is made, so register sees no ".." to refuse; SQL text is checked as
        // written.
    }

    @Test
    void testASymlinkLeadingOutsideIsDenied(@TempDir final Path outside) throws IOException {
        final var secret = Files.writeString(outside.resolve("secret.csv"), "id\n9\n");
        write("linked/a.csv", "id\n1\n");
        Files.createSymbolicLink(directory.resolve("linked/secret.csv"), secret);
        failsWith(engine.execute("SELECT * FROM 'linked'"), Kind.DENIED, "leads outside");
        failsWith(engine.execute("SELECT * FROM 'linked/*.csv'"), Kind.DENIED, "leads outside");
    }

    @Test
    void testAGlobCannotBeWritten() throws IOException {
        write("logs/a.csv", "id\n1\n");
        for (final var sql : List.of("INSERT INTO 'logs/*.csv' VALUES (2)", "DELETE FROM 'logs/*.csv'",
                "CREATE TABLE 'made/*' AS VALUES (1)")) {
            failsWith(engine.execute(sql), Kind.INVALID, "A glob cannot be written");
        }
        try (var creating = creating()) {
            failsWith(creating.execute("INSERT INTO 'new/*' VALUES (1)"), Kind.INVALID, "A glob cannot be written");
        }
        assertFalse(Files.exists(directory.resolve("made")));
        assertFalse(Files.exists(directory.resolve("new")));
    }
}
