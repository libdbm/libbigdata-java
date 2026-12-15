package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Sessions and their transactions ({@link Session}), ported from the Dart library's {@code session_test.dart}.
 */
@Timeout(60)
class SessionTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testTransactionStatementsNeedASession() {
        for (final var sql : List.of("BEGIN", "START TRANSACTION", "COMMIT", "END", "ROLLBACK", "ABORT")) {
            final var error = failsWith(engine.execute(sql), Kind.UNSUPPORTED);
            assertEquals("use SQLEngine.session() for transactions", error.message(), sql);
            try (var stream = engine.stream(sql)) {
                failsWith(stream.findFirst().orElseThrow(), Kind.UNSUPPORTED);
            }
        }
    }

    private static final String ABORTED = "Current transaction is aborted (please ROLLBACK)";

    @Test
    void testOutsideATransactionASessionRunsAsTheEngine() {
        try (var session = engine.session()) {
            assertEquals(List.of(Map.of("n", 7L)), ok(session.execute("SELECT $1 AS n", List.of(7L),
                    ScanOptions.defaults(), null)).rows());
            try (var stream = session.stream("SELECT 1 AS n")) {
                final var batches = stream.toList();
                assertEquals(1, batches.size());
                assertEquals("[{n=1}]", ok(batches.getFirst()).rows().toString());
            }
            failsWith(session.execute("SELECT * FROM missing"), Kind.MISSING);
            // Outside a transaction a failure aborts nothing.
            ok(session.execute("SELECT 1"));
        }
    }

    @Test
    void testDuckDBsErrors() {
        try (var session = engine.session()) {
            failsWith(session.execute("COMMIT"), Kind.INVALID, "cannot commit - no transaction is active");
            failsWith(session.execute("ROLLBACK"), Kind.INVALID, "cannot rollback - no transaction is active");
            ok(session.execute("BEGIN"));
            failsWith(session.execute("START TRANSACTION"), Kind.INVALID,
                    "cannot start a transaction within a transaction");
            // That failure aborted it.
            failsWith(session.execute("SELECT 1"), Kind.INVALID, ABORTED);
            ok(session.execute("ROLLBACK"));
            ok(session.execute("BEGIN"));
            ok(session.execute("SELECT 1"));
            ok(session.execute("END TRANSACTION"));
        }
    }

    @Test
    void testAFailedStatementAbortsTheTransaction() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            failsWith(session.execute("SELECT * FROM missing"), Kind.MISSING);
            for (final var sql : List.of("SELECT 1", "BEGIN", "SELEC 1")) {
                failsWith(session.execute(sql), Kind.INVALID, ABORTED);
            }
            try (var stream = session.stream("SELECT 1")) {
                failsWith(stream.findFirst().orElseThrow(), Kind.INVALID, ABORTED);
            }
            // COMMIT of an aborted transaction rolls it back, and says so.
            failsWith(session.execute("COMMIT"), Kind.INVALID, ABORTED);
            failsWith(session.execute("COMMIT"), Kind.INVALID, "cannot commit - no transaction is active");
        }
    }

    @Test
    void testAStatementThatDoesNotParseAbortsTheTransaction() {
        try (var session = engine.session()) {
            ok(session.execute("BEGIN"));
            failsWith(session.execute("SELEC 1"), Kind.INVALID);
            failsWith(session.execute("SELECT 1"), Kind.INVALID, ABORTED);
            ok(session.execute("ABORT"));
            ok(session.execute("SELECT 1"));
        }
    }

    @Test
    void testOneSessionsTransactionIsItsOwn() {
        try (var first = engine.session(); var second = engine.session()) {
            ok(first.execute("BEGIN"));
            // The second has no transaction: its failure aborts nothing of the first's, and its COMMIT finds none.
            failsWith(second.execute("SELECT * FROM missing"), Kind.MISSING);
            failsWith(second.execute("COMMIT"), Kind.INVALID, "cannot commit - no transaction is active");
            ok(first.execute("SELECT 1"));
            ok(engine.execute("SELECT 1"));
            ok(first.execute("COMMIT"));
        }
    }

    @Test
    void testAReadOnlyEngineHasTransactions() {
        try (var reader = ok(SQLEngine.open(EngineOptions.builder().readOnly(true).build()));
                var session = reader.session()) {
            ok(session.execute("BEGIN"));
            ok(session.execute("SELECT 1"));
            ok(session.execute("COMMIT"));
            ok(session.execute("BEGIN"));
            failsWith(session.execute("CREATE TABLE x AS SELECT 1 AS n"), Kind.DENIED);
            ok(session.execute("ROLLBACK"));
        }
    }

    @Test
    void testCloseAndDisposeRollBack() {
        final var session = engine.session();
        ok(session.execute("BEGIN"));
        session.close();
        failsWith(session.execute("SELECT 1"), Kind.INVALID, "the session is closed");
        try (var stream = session.stream("SELECT 1")) {
            failsWith(stream.findFirst().orElseThrow(), Kind.INVALID, "the session is closed");
        }
        // Closing twice is fine.
        session.close();
        final var open = engine.session();
        ok(open.execute("BEGIN"));
        ok(engine.dispose(Duration.ofSeconds(30)));
        failsWith(open.execute("SELECT 1"), Kind.INVALID, "the session is closed");
    }

    @Test
    void testDisposeRefusesNewWork() {
        ok(engine.dispose(Duration.ofSeconds(30)));
        assertThrows(IllegalStateException.class, engine::session);
        assertThrows(IllegalStateException.class, () -> engine.execute("SELECT 1"));
        assertThrows(IllegalStateException.class, () -> engine.stream("SELECT 1"));
    }
}
