package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.StorageTransactionLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code COPY ... TO} in a session's transaction, on an engine with a transaction log, ported from the
 * {@code COPY ... TO} group of the Dart library's {@code session_test.dart}: the file is staged beside its target,
 * read by the transaction alone, and published by COMMIT or deleted by ROLLBACK.
 */
@Timeout(60)
class SessionCopyTests {

    @TempDir
    Path temporary;

    private Path directory;
    private SQLEngine lake;

    @BeforeEach
    void setup() throws IOException {
        directory = temporary.toRealPath();
        lake = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).transactions(new StorageTransactionLog(
                new MemoryStorage(), Location.parse("mem://log/transactions").value())).mounts(List.of(
                        new Mount(
                                new LocalStorage(), Location.file(directory.toString()))))
                .build()));
        ok(lake.execute("CREATE TABLE m AS SELECT 1 AS n"));
    }

    @AfterEach
    void teardown() {
        lake.close();
    }

    /**
     * The names in the directory, hidden ones included, in order.
     */
    private List<String> names() throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.map(file -> file.getFileName().toString()).sorted().toList();
        }
    }

    /**
     * The {@code n} values of {@code sql} run by {@code run}, as longs, or the kind of its failure.
     */
    private static Object read(final Function<String, Result<Table, ErrorDetails>> run, final String sql) {
        return switch (run.apply(sql)) {
            case Ok<Table, ErrorDetails>(var table) -> table.rows().stream().map(row -> ((Number) row.get("n"))
                    .longValue()).toList();
            case Result<Table, ErrorDetails> failed -> failed.error().kind();
        };
    }

    @Test
    void testACopyToIsStaged() throws IOException {
        final var before = names();
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            final var copied = ok(session.execute("COPY m TO 'out.csv'"));
            assertEquals(List.of(Map.of("Count", 1L)), copied.rows());
            assertFalse(Files.exists(directory.resolve("out.csv")));
            final var staged = new HashSet<>(names());
            before.forEach(staged::remove);
            assertEquals(1, staged.size());
            assertTrue(staged.iterator().next().matches("^\\.out\\.csv\\..+\\.staged$"), staged::toString);
            // The transaction reads what it staged; nothing else does.
            assertEquals(List.of(1L), read(session::execute, "SELECT n FROM 'out.csv'"));
            assertTrue(read(lake::execute, "SELECT n FROM 'out.csv'") instanceof Kind);
            ok(session.execute("ROLLBACK"));
        }
        assertEquals(before, names());
    }

    @Test
    void testAGlobReadsAFileTheTransactionStaged() {
        ok(lake.execute("COPY (SELECT 5 AS n) TO 'other.csv'"));
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("COPY m TO 'out.csv'"));
            assertEquals(List.of(1L, 5L), read(session::execute, "SELECT n FROM '*.csv' ORDER BY n"));
            assertEquals(List.of(5L), read(lake::execute, "SELECT n FROM '*.csv'"));
            ok(session.execute("ROLLBACK"));
        }
    }

    @Test
    void testEachFormatIsStaged() {
        for (final var file : List.of("out.csv", "out.parquet", "out.json", "out.arrow", "out.avro")) {
            try (var session = lake.session()) {
                ok(session.execute("BEGIN"));
                ok(session.execute("COPY (SELECT 7 AS n) TO '" + file + "'"));
                assertEquals(List.of(7L), read(session::execute, "SELECT n FROM '" + file + "'"), file);
                assertFalse(Files.exists(directory.resolve(file)), file);
                ok(session.execute("ROLLBACK"));
            }
        }
    }

    @Test
    void testATableFunctionReadsAFileTheTransactionStaged() {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            for (final var pair : List.of(List.of("out.avro", "read_avro"), List.of("out.parquet",
                    "read_parquet"))) {
                ok(session.execute("COPY (SELECT 7 AS n) TO '" + pair.getFirst() + "'"));
                final var sql = "SELECT n FROM " + pair.getLast() + "('" + pair.getFirst() + "')";
                assertEquals(List.of(7L), read(session::execute, sql), pair.getLast());
                assertTrue(read(lake::execute, sql) instanceof Kind, pair.getLast());
            }
            ok(session.execute("ROLLBACK"));
        }
    }

    @Test
    void testAStagedFileIsWhatACopyWrites() throws IOException {
        for (final var file : List.of("out.csv", "out.json", "out.arrow")) {
            ok(lake.execute("COPY m TO 'plain-" + file + "'"));
            try (var session = lake.session()) {
                ok(session.execute("BEGIN"));
                ok(session.execute("COPY m TO '" + file + "'"));
                final var staged = names().stream().filter(name -> name.startsWith("." + file + ".")).toList();
                assertEquals(1, staged.size(), file);
                assertArrayEquals(Files.readAllBytes(directory.resolve("plain-" + file)), Files.readAllBytes(
                        directory.resolve(staged.getFirst())), file);
                ok(session.execute("ROLLBACK"));
            }
        }
    }

    @Test
    void testALaterCopyReplacesTheStagedFile() throws IOException {
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("COPY (SELECT 1 AS n) TO 'out.csv'"));
            ok(session.execute("COPY (SELECT 2 AS n) TO 'out.csv'"));
            assertEquals(List.of(2L), read(session::execute, "SELECT n FROM 'out.csv'"));
            assertEquals(1, names().stream().filter(name -> name.contains("out.csv")).count());
        }
        assertEquals(List.of(), names().stream().filter(name -> name.contains("out.csv")).toList());
    }

    @Test
    void testACommitPublishesAStagedFile() throws IOException {
        final var before = names();
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("COPY m TO 'out.csv'"));
            ok(session.execute("COMMIT"));
        }
        final var expected = new ArrayList<>(before);
        expected.add("out.csv");
        assertEquals(expected.stream().sorted().toList(), names());
        assertEquals("n\n1", Files.readString(directory.resolve("out.csv")));
    }

    @Test
    void testALakeWriteBesideACopyIsUnchanged() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), Location.file(directory.resolve("d")
                .toString()), ok(Table.rows("d", List.of(Map.<String, Object>of("n", 1L))))));
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("COPY m TO 'out.csv'"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            assertEquals(List.of(1L, 2L), read(session::execute, "SELECT n FROM 'd' ORDER BY n"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(List.of(1L, 2L), read(lake::execute, "SELECT n FROM 'd' ORDER BY n"));
        assertEquals(List.of(1L), read(lake::execute, "SELECT n FROM 'out.csv'"));
        try (Stream<Path> files = Files.walk(directory)) {
            assertEquals(List.of(), files.map(Path::toString).filter(name -> name.endsWith(".staged")).toList());
        }
    }
}
