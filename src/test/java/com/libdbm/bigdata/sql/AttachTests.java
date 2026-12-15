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
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link SQLEngine#attach}: each top-level entry of a directory registered as its own table, all or none.
 */
class AttachTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(LOCAL,
                Location.file(directory.toAbsolutePath().toString())))).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private void write(final String name, final String text) throws IOException {
        final var path = directory.resolve(name);
        Files.createDirectories(path.getParent());
        Files.writeString(path, text);
    }

    private void parquet(final String name, final long... values) {
        final var rows = LongStream.of(values).mapToObj(value -> Map.<String, Object>of("v", value))
                .toList();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(directory.resolve(name)
                .toAbsolutePath().toString()), ok(
                        Table.rows("t", rows, new Schema(List.of(Field.of("v",
                                DataType.INT64, false)))))));
    }

    private long count(final String table) {
        return (Long) ok(engine.execute("SELECT COUNT(*) AS n FROM " + table)).rows().getFirst().get("n");
    }

    @Test
    void testEachFileAFormatReadsIsATable() throws IOException {
        write("exports/a.csv", "id\n1\n2\n");
        parquet("exports/b.parquet", 1, 2, 3);
        write("exports/c.json", "[{\"id\": 1}]");
        assertEquals(List.of("a", "b", "c"), ok(engine.attach(Location.file("exports"))));
        assertEquals(2L, count("a"));
        assertEquals(3L, count("b"));
        assertEquals(1L, count("c"));
    }

    @Test
    void testHiddenAndUnreadableNamesAreSkipped() throws IOException {
        write("exports/a.csv", "id\n1\n");
        write("exports/_SUCCESS", "");
        write("exports/.hidden.csv", "id\n1\n");
        write("exports/notes.txt", "hello");
        write("exports/_temporary.csv", "id\n1\n");
        assertEquals(List.of("a"), ok(engine.attach(Location.file("exports"))));
    }

    @Test
    void testTwoFilesOfOneNameFailAndRegisterNothing() throws IOException {
        write("exports/a.csv", "id\n1\n");
        write("exports/orders.csv", "id\n1\n");
        write("exports/Orders.json", "[{\"id\": 1}]");
        final var error = failsWith(engine.attach(Location.file("exports")), Kind.INVALID);
        assertTrue(error.message().contains("Orders.json") && error.message().contains("orders.csv"),
                error.message());
        assertEquals(List.of(), engine.tables());
    }

    @Test
    void testANameAlreadyRegisteredFailsAndRegistersNothing() throws IOException {
        write("one.csv", "id\n1\n");
        ok(engine.register("A", Location.file("one.csv")));
        write("exports/a.csv", "id\n1\n2\n");
        write("exports/b.csv", "id\n1\n");
        failsWith(engine.attach(Location.file("exports")), Kind.INVALID, "\"a\" is already registered");
        assertEquals(List.of("a"), engine.tables());
        assertEquals(1L, count("a"));
    }

    @Test
    void testAnUnreadableFileFailsAndRegistersNothing() throws IOException {
        write("exports/a.csv", "id\n1\n");
        write("exports/broken.parquet", "not parquet");
        final var error = engine.attach(Location.file("exports")).error();
        assertTrue(error.message().contains("broken.parquet"), error.message());
        assertEquals(List.of(), engine.tables());
    }

    @Test
    void testALocationThatHoldsNoTablesFails() throws IOException {
        write("one.csv", "id\n1\n");
        write("empty/notes.txt", "hello");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("delta")
                .toAbsolutePath().toString()), DMLTests.rows(1)));
        failsWith(engine.attach(Location.file("one.csv")), Kind.MISSING, "is not a directory");
        failsWith(engine.attach(Location.file("nowhere")), Kind.MISSING, "is not a directory");
        failsWith(engine.attach(Location.file("empty")), Kind.MISSING, "holds no file or directory to register");
        failsWith(engine.attach(Location.file("delta")), Kind.UNSUPPORTED, "use register");
    }

    @Test
    void testALocationOutsideTheMountIsDenied() {
        failsWith(engine.attach(Location.file("..")), Kind.DENIED, "Access denied");
    }

    // Subdirectories

    @Test
    void testATableSubdirectoryIsItsTableAndAPlainOneADataset() throws IOException {
        write("exports/a.csv", "id\n1\n");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("exports/d")
                .toAbsolutePath().toString()), DMLTests.rows(1, 2, 3)));
        write("exports/e/one.csv", "id\n1\n");
        write("exports/e/two.csv", "id\n2\n3\n");
        write("exports/year=2024/x.csv", "id\n1\n");
        write("exports/_tmp/x.csv", "id\n1\n");
        write("exports/.git/x.csv", "id\n1\n");
        assertEquals(List.of("a", "d", "e"), ok(engine.attach(Location.file("exports"))));
        assertEquals(3L, count("d"));
        assertEquals(3L, count("e"));
        // A dataset keeps the listing it was attached with, as register keeps it.
        write("exports/e/three.csv", "id\n4\n");
        assertEquals(3L, count("e"));
    }

    @Test
    void testASubdirectoryThatCannotBeReadFailsTheCall() throws IOException {
        write("exports/a.csv", "id\n1\n");
        write("exports/mixed/x.csv", "id\n1\n");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("exports/mixed/t")
                .toAbsolutePath().toString()), DMLTests.rows(1)));
        final var error = failsWith(engine.attach(Location.file("exports")), Kind.UNSUPPORTED);
        assertTrue(error.message().contains("mixed"), error.message());
        assertEquals(List.of(), engine.tables());
    }

    @Test
    void testAFileAndADirectoryOfOneNameClash() throws IOException {
        write("exports/orders.csv", "id\n1\n");
        write("exports/orders/x.csv", "id\n1\n");
        failsWith(engine.attach(Location.file("exports")), Kind.INVALID, "give the table name \"orders\"");
    }

    @Test
    void testPrefixesOnAMemoryStorageAreDatasets() {
        final var storage = new MemoryStorage();
        final var root = ok(Location.parse("mem://store/root"));
        for (final var path : List.of("exports/a.csv", "exports/logs/x.csv", "exports/logs/y.csv")) {
            ok(storage.publish(ok(root.child(path)), "id\n1\n".getBytes(StandardCharsets.UTF_8)));
        }
        try (var memory = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(storage, root)))
                .build()))) {
            assertEquals(List.of("a", "logs"), ok(memory.attach(ok(Location.parse("exports")))));
            assertEquals(2L, (Long) ok(memory.execute("SELECT COUNT(*) AS n FROM logs")).rows().getFirst()
                    .get("n"));
        }
    }

    @Test
    void testDMLOnAnAttachedNameIsRefused() throws IOException {
        write("exports/a.csv", "id\n1\n");
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("exports/d")
                .toAbsolutePath().toString()), DMLTests.rows(1)));
        write("in.csv", "id\n2\n");
        try (var writer = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(LOCAL,
                Location.file(directory.toAbsolutePath().toString())))).build()))) {
            assertEquals(List.of("a", "d"), ok(writer.attach(Location.file("exports"))));
            ok(writer.register("r", Location.file("exports/a.csv")));
            final var before = Files.readString(directory.resolve("exports/a.csv"));
            // A write would land in a table the name's file hides, and be lost: each is refused, as Dart refuses it.
            for (final var name : List.of("a", "d", "r")) {
                for (final var sql : List.of("INSERT INTO " + name + " VALUES (3)", "COPY " + name
                        + " FROM 'in.csv'", "UPDATE " + name + " SET id = 4", "DELETE FROM " + name,
                        "MERGE INTO " + name + " USING (SELECT 1 AS k) s ON " + name
                                + ".id = s.k WHEN MATCHED THEN DELETE")) {
                    failsWith(writer.execute(sql), Kind.UNSUPPORTED, name + " is registered from ");
                }
                assertEquals(1L, ok(writer.execute("SELECT count(*) AS n FROM " + name)).rows().getFirst().get("n"),
                        name);
            }
            assertEquals(before, Files.readString(directory.resolve("exports/a.csv")));
            try (var log = Files.list(directory.resolve("exports/d/_delta_log"))) {
                assertEquals(1L, log.filter(file -> file.toString().endsWith(".json")).count());
            }
            // The table is written by its path.
            write("d.csv", "id,name,p\n2,n2,2\n");
            assertEquals(List.of(Map.of("Count", 1L)), ok(writer.execute("COPY 'exports/d' FROM 'd.csv'")).rows());
        }
    }
}
