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
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A transaction's engine names (tables and views), ported from the Dart library's {@code session_test.dart} group
 * "engine names" and {@code table_catalog_test.dart}: its changes are its own until COMMIT, a ROLLBACK or close
 * discards them, a name is pinned at its first read, a dropped name leaves its listing, and an attached name keeps
 * its attachment.
 */
@Timeout(60)
class SessionCatalogTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(
                new LocalStorage(), Location.file(directory.toString())))).build()));
        ok(engine.execute("CREATE TABLE t AS SELECT 1 AS n"));
        ok(engine.execute("CREATE TABLE u AS SELECT 2 AS n"));
        ok(engine.execute("CREATE VIEW w AS SELECT n FROM u"));
    }

    @AfterEach
    void teardown() {
        engine.close();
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
    void testATransactionsChangesAreItsOwnUntilCommit() {
        try (var session = engine.session(); var other = engine.session()) {
            final Function<String, Result<Table, ErrorDetails>> mine = session::execute;
            ok(session.execute("BEGIN"));
            for (final var sql : List.of("CREATE TABLE c AS SELECT 3 AS n", "CREATE VIEW v AS SELECT n FROM c",
                    "INSERT INTO t VALUES (4)", "DROP VIEW w", "DROP TABLE u",
                    // A name dropped in the transaction can be made again in it.
                    "CREATE TABLE u AS SELECT 7 AS n", "CREATE VIEW w AS SELECT 8 AS n")) {
                ok(session.execute(sql));
            }
            assertEquals(List.of(3L), read(mine, "SELECT n FROM v"));
            assertEquals(List.of(1L, 4L), read(mine, "SELECT n FROM t ORDER BY n"));
            assertEquals(List.of(8L), read(mine, "SELECT n FROM w"));
            assertEquals(List.of(7L), read(mine, "SELECT n FROM u"));
            // Another session, and the engine, see none of it.
            for (final Function<String, Result<Table, ErrorDetails>> run : List
                    .<Function<String, Result<Table, ErrorDetails>>>of(engine::execute, other::execute)) {
                assertEquals(Kind.MISSING, read(run, "SELECT n FROM c"));
                assertEquals(Kind.MISSING, read(run, "SELECT n FROM v"));
                assertEquals(List.of(1L), read(run, "SELECT n FROM t"));
                assertEquals(List.of(2L), read(run, "SELECT n FROM w"));
                assertEquals(List.of(2L), read(run, "SELECT n FROM u"));
            }
            ok(session.execute("COMMIT"));
            assertEquals(List.of(3L), read(engine::execute, "SELECT n FROM v"));
            assertEquals(List.of(1L, 4L), read(engine::execute, "SELECT n FROM t ORDER BY n"));
            assertEquals(List.of(8L), read(engine::execute, "SELECT n FROM w"));
            assertEquals(List.of(7L), read(engine::execute, "SELECT n FROM u"));
        }
    }

    @Test
    void testRollbackLeavesTheEngineAsItWas() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("CREATE TABLE c AS SELECT 3 AS n"));
            ok(session.execute("DELETE FROM t"));
            ok(session.execute("DROP VIEW w"));
            ok(session.execute("ROLLBACK"));
        }
        assertEquals(Kind.MISSING, read(engine::execute, "SELECT n FROM c"));
        assertEquals(List.of(1L), read(engine::execute, "SELECT n FROM t"));
        assertEquals(List.of(2L), read(engine::execute, "SELECT n FROM w"));
        // Closing a session rolls back too.
        final var closed = engine.session();
        ok(closed.execute("BEGIN"));
        ok(closed.execute("DROP TABLE t"));
        assertEquals(Kind.MISSING, read(closed::execute, "SELECT n FROM t"));
        closed.close();
        assertEquals(List.of(1L), read(engine::execute, "SELECT n FROM t"));
    }

    @Test
    void testTheFirstReadPinsATable() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            assertEquals(List.of(1L), read(session::execute, "SELECT n FROM t"));
            ok(engine.execute("INSERT INTO t VALUES (5)"));
            assertEquals(List.of(1L), read(session::execute, "SELECT n FROM t"));
            assertEquals(List.of(1L, 5L), read(engine::execute, "SELECT n FROM t ORDER BY n"));
            ok(session.execute("COMMIT"));
            // A read changes nothing at COMMIT.
            assertEquals(List.of(1L, 5L), read(engine::execute, "SELECT n FROM t ORDER BY n"));
        }
    }

    @Test
    void testATableNotReadShowsLaterChanges() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(engine.execute("INSERT INTO u VALUES (6)"));
            assertEquals(List.of(2L, 6L), read(session::execute, "SELECT n FROM u ORDER BY n"));
            ok(session.execute("ROLLBACK"));
        }
    }

    @Test
    void testADroppedTableLeavesTheListing() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            for (final var sql : List.of("SELECT n FROM t", "DROP TABLE t", "CREATE VIEW t AS SELECT 2 AS n")) {
                ok(session.execute(sql));
            }
            assertEquals(List.of(2L), read(session::execute, "SELECT n FROM t"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(List.of(2L), read(engine::execute, "SELECT n FROM t"));
        assertEquals(List.of("u"), engine.tables());
    }

    @Test
    void testADropCommits() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("DROP VIEW w"));
            ok(session.execute("DROP TABLE t"));
            ok(session.execute("COMMIT"));
        }
        // The view over u is gone, and u stays.
        assertEquals(Kind.MISSING, read(engine::execute, "SELECT n FROM w"));
        assertEquals(List.of(2L), read(engine::execute, "SELECT n FROM u"));
        assertEquals(Kind.MISSING, read(engine::execute, "SELECT n FROM t"));
    }

    @Test
    void testAChangeToAChangedNameIsAConflict() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO t VALUES (5)"));
            ok(engine.execute("INSERT INTO t VALUES (7)"));
            failsWith(session.execute("COMMIT"), Kind.CONFLICT, "Another session changed t");
            assertEquals(List.of(1L, 7L), read(engine::execute, "SELECT n FROM t ORDER BY n"));
            // The transaction is over.
            failsWith(session.execute("ROLLBACK"), Kind.INVALID, "cannot rollback - no transaction is active");
        }
    }

    @Test
    void testANameReadAndChangedElsewhereIsAConflict() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("SELECT n FROM t"));
            ok(session.execute("CREATE TABLE x AS SELECT 1 AS n"));
            ok(engine.execute("INSERT INTO t VALUES (7)"));
            failsWith(session.execute("COMMIT"), Kind.CONFLICT, "changed t");
        }
        assertEquals(Kind.MISSING, read(engine::execute, "SELECT n FROM x"));
    }

    @Test
    void testANameCreatedElsewhereIsAConflict() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("CREATE TABLE y AS SELECT 1 AS n"));
            ok(engine.execute("CREATE TABLE y AS SELECT 9 AS n"));
            failsWith(session.execute("COMMIT"), Kind.CONFLICT, "changed y");
        }
        assertEquals(List.of(9L), read(engine::execute, "SELECT n FROM y"));
    }

    @Test
    void testAChangeToAnotherNameCommits() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("INSERT INTO t VALUES (5)"));
            ok(engine.execute("INSERT INTO u VALUES (7)"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(List.of(1L, 5L), read(engine::execute, "SELECT n FROM t ORDER BY n"));
        assertEquals(List.of(2L, 7L), read(engine::execute, "SELECT n FROM u ORDER BY n"));
        ok(engine.execute("INSERT INTO t VALUES (8)"));
        assertEquals(List.of(1L, 5L, 8L), read(engine::execute, "SELECT n FROM t ORDER BY n"));
    }

    @Test
    void testAReadOnlyTransactionCommits() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("SELECT n FROM t"));
            ok(engine.execute("INSERT INTO t VALUES (7)"));
            ok(session.execute("COMMIT"));
        }
        assertEquals(List.of(1L, 7L), read(engine::execute, "SELECT n FROM t ORDER BY n"));
    }

    @Test
    void testAnAttachedNameKeepsItsAttachmentInATransaction() {
        final var at = Location.file(directory.resolve("d").toString());
        ok(new DeltaWriter(DeltaOptions.defaults()).write(new LocalStorage(), at, ok(Table.rows("d", List.of(Map.of(
                "n", 1L))))));
        ok(engine.register("d", at));
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            failsWith(session.execute("DROP TABLE d"), Kind.UNSUPPORTED, "in a transaction");
        }
        assertEquals(List.of(1L), read(engine::execute, "SELECT n FROM d"));
    }
}
