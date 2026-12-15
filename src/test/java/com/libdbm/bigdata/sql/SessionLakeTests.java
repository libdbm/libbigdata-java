package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.StorageTransactionLog;
import com.libdbm.bigdata.storage.TransactionLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Lake tables in a session's transaction, ported from the Dart library's {@code session_test.dart}: the writes a
 * transaction refuses because a ROLLBACK could not take them back, each lake table pinned at its first read, and
 * the writes a transaction stages over its pins.
 */
@Timeout(60)
class SessionLakeTests {

    private static final String ABORTED = "Current transaction is aborted (please ROLLBACK)";

    @TempDir
    Path directory;

    private final List<SQLEngine> engines = new ArrayList<>();

    @BeforeEach
    void setup() throws IOException {
        final var one = ok(Table.rows("d", List.of(Map.of("n", 1L))));
        ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), Location.file(directory.resolve("d")
                .toString()), one));
        ok(new IcebergWriter(IcebergOptions.defaults()).write(new LocalStorage(), Location.file(directory.resolve(
                "ice").toString()), one));
        Files.writeString(directory.resolve("f.csv"), "n\n1\n");
    }

    @AfterEach
    void teardown() {
        engines.forEach(SQLEngine::close);
    }

    /**
     * A writable engine over the temporary directory, with {@code log}, or none when null, and {@code create}.
     */
    private SQLEngine engine(final TransactionLog log, final boolean create) {
        final var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).create(create).transactions(log)
                .mounts(List.of(new Mount(new LocalStorage(), Location.file(directory.toString())))).build()));
        engines.add(engine);
        return engine;
    }

    private static TransactionLog log() {
        return new StorageTransactionLog(new MemoryStorage(), Location.parse("mem://log/transactions").value());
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

    /**
     * The commits in the Delta log of the table at {@code d}.
     */
    private long commits() throws IOException {
        try (var files = Files.list(directory.resolve("d/_delta_log"))) {
            return files.filter(file -> file.toString().endsWith(".json")).count();
        }
    }

    @Test
    void testATransactionRefusesAWriteItCannotTakeBack() throws IOException {
        final var lake = engine(null, false);
        ok(lake.execute("CREATE TABLE m AS SELECT 1 AS n"));
        final var logless = "needs a transaction log";
        final var before = "create it before BEGIN";
        for (final var pair : List.of(List.of("INSERT INTO 'd' VALUES (2)", logless),
                List.of("UPDATE 'd' SET n = 3", logless), List.of("DELETE FROM 'd'", logless),
                List.of("MERGE INTO 'd' USING m ON d.n = m.n WHEN MATCHED THEN DELETE", logless),
                List.of("COPY 'd' FROM 'f.csv'", logless), List.of("COPY m TO 'out.csv'", logless),
                List.of("CREATE TABLE 'e' AS SELECT 1 AS n", before))) {
            try (var session = lake.session()) {
                ok(session.execute("BEGIN"));
                failsWith(session.execute(pair.getFirst()), Kind.UNSUPPORTED, pair.getLast());
                // The refusal aborts the transaction.
                failsWith(session.execute("SELECT 1"), Kind.INVALID, ABORTED);
            }
        }
        assertEquals(List.of(1L), read(lake::execute, "SELECT n FROM 'd'"));
        assertEquals(1, commits());
        assertFalse(Files.exists(directory.resolve("e")));
        assertFalse(Files.exists(directory.resolve("out.csv")));
        // A registered table is the transaction's to change.
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO m VALUES (2)"));
            ok(session.execute("COPY m FROM 'f.csv'"));
            assertEquals(List.of(1L, 1L, 2L), read(session::execute, "SELECT n FROM m ORDER BY n"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(List.of(1L, 1L, 2L), read(lake::execute, "SELECT n FROM m ORDER BY n"));
    }

    @Test
    void testAnInsertThatWouldCreateATableIsRefused() {
        final var lake = engine(log(), true);
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            failsWith(session.execute("INSERT INTO 'e' VALUES (1)"), Kind.UNSUPPORTED,
                    "INSERT of the lake table e in a transaction is not supported: create it before BEGIN");
        }
        assertFalse(Files.exists(directory.resolve("e")));
        // Outside a transaction it creates the table.
        ok(lake.execute("INSERT INTO 'e' VALUES (1)"));
    }

    @Test
    void testAWriteToAnotherFormatIsRefused() {
        final var mutations = new TestMutations(DMLTests.rows(1, 2));
        final var lake = DMLTests.engine(engines, Map.of("t", mutations), EngineOptions.builder().readOnly(false)
                .transactions(log()));
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            failsWith(session.execute("DELETE FROM 't'"), Kind.UNSUPPORTED, "DELETE of the lake table t in a "
                    + "transaction is not supported yet: it would commit at once, and a ROLLBACK could not take it "
                    + "back");
        }
        assertEquals(List.of(2L), read(lake::execute, "SELECT count(*) AS n FROM 't'"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {"'d' | INSERT INTO 'd' VALUES (2)",
            "a | INSERT INTO 'd' VALUES (2)",
            "'ice' | INSERT INTO 'ice' VALUES (2)"})
    void testTheFirstReadPins(final String from, final String insert) {
        final var lake = engine(null, false);
        ok(lake.register("a", Location.file(directory.resolve("d").toString())));
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            assertEquals(List.of(1L), read(session::execute, "SELECT n FROM " + from));
            ok(lake.execute(insert));
            assertEquals(List.of(1L), read(session::execute, "SELECT n FROM " + from));
            assertEquals(List.of(1L, 2L), read(lake::execute, "SELECT n FROM " + from + " ORDER BY n"));
            // A stream reads through the pin too, though its scan opens at the first batch.
            assertEquals("[{n=1}]", session.stream("SELECT n FROM " + from).map(batch -> ok(batch).rows())
                    .flatMap(List::stream).toList().toString());
            ok(session.execute("COMMIT"));
            assertEquals(List.of(1L, 2L), read(session::execute, "SELECT n FROM " + from + " ORDER BY n"));
        }
    }

    @Test
    void testAPinIsTakenPerTableAtItsFirstRead() {
        final var lake = engine(null, false);
        ok(lake.register("a", Location.file(directory.resolve("d").toString())));
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            assertEquals(List.of(1L), read(session::execute, "SELECT n FROM 'd'"));
            ok(lake.execute("INSERT INTO 'ice' VALUES (2)"));
            // Not read before the other writer's commit: read as it is now.
            assertEquals(List.of(1L, 2L), read(session::execute, "SELECT n FROM 'ice' ORDER BY n"));
            // A path and an attached name of one table share its pin.
            ok(lake.execute("INSERT INTO 'd' VALUES (3)"));
            assertEquals(List.of(1L), read(session::execute, "SELECT n FROM a"));
            ok(session.execute("ROLLBACK"));
        }
    }

    @Test
    void testAPlainFileIsReadAsItIs() throws IOException {
        final var lake = engine(null, false);
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            assertEquals(List.of(1L), read(session::execute, "SELECT n FROM 'f.csv'"));
            Files.writeString(directory.resolve("f.csv"), "n\n4\n");
            assertEquals(List.of(4L), read(session::execute, "SELECT n FROM 'f.csv'"));
            ok(session.execute("ROLLBACK"));
        }
    }

    /**
     * The files under {@code name}, recursively, with those of {@code _delta_log} left out.
     */
    private Set<Path> files(final String name) throws IOException {
        try (var walk = Files.walk(directory.resolve(name))) {
            return walk.filter(Files::isRegularFile).filter(file -> !file.toString().contains("_delta_log"))
                    .collect(Collectors.toSet());
        }
    }

    /**
     * A writable engine with a transaction log and the engine table {@code m}, holding 2.
     */
    private SQLEngine logged() {
        final var lake = engine(log(), false);
        ok(lake.execute("CREATE TABLE m AS SELECT 2 AS n"));
        return lake;
    }

    @Test
    void testAWriteIsTheTransactionsOwn() throws IOException {
        final var lake = logged();
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            // A staged write has no version until COMMIT.
            assertEquals(List.of(Map.of("version", -1L)), ok(session.execute("UPDATE 'd' SET n = 10")).rows());
            assertEquals(List.of(10L), read(session::execute, "SELECT n FROM 'd'"));
            assertEquals(List.of(1L), read(lake::execute, "SELECT n FROM 'd'"));
            assertEquals(1, commits());
            ok(session.execute("ROLLBACK"));
        }
    }

    @Test
    void testEveryWriteStages() throws IOException {
        final var lake = logged();
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            for (final var sql : List.of("INSERT INTO 'd' VALUES (2)", "INSERT INTO 'd' SELECT n + 1 FROM 'd'",
                    "UPDATE 'd' SET n = n * 10 WHERE n > 1", "DELETE FROM 'd' WHERE n = 20",
                    "MERGE INTO 'd' USING m ON d.n = m.n WHEN NOT MATCHED THEN INSERT *", "COPY 'd' FROM 'f.csv'")) {
                ok(session.execute(sql));
            }
            // [1], [1, 2], [1, 2, 2, 3], [1, 20, 20, 30], [1, 30], [1, 2, 30], [1, 1, 2, 30].
            assertEquals(List.of(1L, 1L, 2L, 30L), read(session::execute, "SELECT n FROM 'd' ORDER BY n"));
            assertEquals(List.of(1L), read(lake::execute, "SELECT n FROM 'd'"));
            assertEquals(1, commits());
            ok(session.execute("ROLLBACK"));
        }
    }

    @Test
    void testAFileALaterStatementRemovesIsDeleted() throws IOException {
        final var lake = logged();
        final var before = files("d").size();
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            assertEquals(before + 1, files("d").size());
            ok(session.execute("DELETE FROM 'd' WHERE n = 2"));
            assertEquals(before, files("d").size());
            assertEquals(List.of(1L), read(session::execute, "SELECT n FROM 'd'"));
            ok(session.execute("ROLLBACK"));
        }
    }

    @Test
    void testRollbackDeletesWhatWasStaged() throws IOException {
        final var lake = logged();
        final var before = files("d");
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO 'd' VALUES (2)"));
            ok(session.execute("UPDATE 'd' SET n = 7"));
            ok(session.execute("ROLLBACK"));
        }
        assertEquals(before, files("d"));
        assertEquals(List.of(1L), read(lake::execute, "SELECT n FROM 'd'"));
        // So does closing the session.
        final var closed = lake.session();
        ok(closed.execute("BEGIN"));
        ok(closed.execute("INSERT INTO 'd' VALUES (2)"));
        closed.close();
        assertEquals(before, files("d"));
    }

    @Test
    void testAnIcebergWriteIsTheTransactionsOwn() throws IOException {
        final var lake = logged();
        final var before = files("ice");
        try (var session = lake.session()) {
            ok(session.execute("BEGIN"));
            assertEquals(List.of(Map.of("version", -1L)), ok(session.execute("INSERT INTO 'ice' VALUES (2)"))
                    .rows());
            // Each statement builds on the one before it.
            ok(session.execute("UPDATE 'ice' SET n = n * 10 WHERE n = 2"));
            ok(session.execute("DELETE FROM 'ice' WHERE n = 1"));
            assertEquals(List.of(20L), read(session::execute, "SELECT n FROM 'ice'"));
            assertEquals(List.of(1L), read(lake::execute, "SELECT n FROM 'ice'"));
            // No metadata version is published.
            assertEquals(before.stream().filter(path -> path.toString().endsWith(".metadata.json")).collect(
                    Collectors.toSet()),
                    files("ice").stream().filter(path -> path.toString().endsWith(
                            ".metadata.json")).collect(Collectors.toSet()));
            ok(session.execute("ROLLBACK"));
        }
        assertEquals(before, files("ice"));
        assertEquals(List.of(1L), read(lake::execute, "SELECT n FROM 'ice'"));
    }
}
