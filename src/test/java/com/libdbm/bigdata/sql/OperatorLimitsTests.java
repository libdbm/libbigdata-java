package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Operator limits: {@code maxOutputRows} holds only output that can exceed what an operator reads, and names the
 * operator; and for a join residual that rejects every pair, the candidate pairs a hash, semi or anti join's residual
 * is evaluated on count against {@code maxJoinPairs}, and the probe answers its deadline. The spill writer and
 * the other resource tests are in {@code ResourceTests}.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class OperatorLimitsTests {

    @TempDir
    Path directory;

    /**
     * The files left under the spill directory, a session's live marker aside.
     */
    private long spilled() throws IOException {
        try (Stream<Path> paths = Files.walk(directory)) {
            return paths.filter(Files::isRegularFile).filter(path -> !path.toString().endsWith(".live")).count();
        }
    }

    @Nested
    class MaxOutputRows {

        private SQLEngine engine;

        @BeforeEach
        void setup() {
            engine = ok(SQLEngine.open(EngineOptions.builder().maxOutputRows(1000L).directory(directory).build()));
            final var t = new ArrayList<Map<String, Object>>();
            final var u = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 5000; i++) {
                t.add(Map.of("k", (long) i, "g", (long) (i % 3)));
                u.add(Map.of("k", (long) i));
            }
            ok(engine.register("t", ok(Table.rows("t", t))));
            ok(engine.register("u", ok(Table.rows("u", u))));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        // Each reads 5,000 rows and gives at most 5,000 (or 10,000 for UNION ALL), past the cap of 1,000, which none
        // of them is held to.
        private void answers(final String sql, final int rows) {
            final var unlimited = ScanOptions.builder().maxRows(null).build();
            assertEquals(rows, ok(engine.execute(sql, unlimited)).size(), sql);
        }

        @Test
        void testNOTINIsNotHeldToIt() {
            answers("SELECT k FROM t WHERE k NOT IN (SELECT k FROM u WHERE k < 10)", 4990);
        }

        @Test
        void testINORIsNotHeldToIt() {
            answers("SELECT k FROM t WHERE k IN (SELECT k FROM u WHERE k < 10) OR k > 4000", 1009);
        }

        @Test
        void testEXISTSORIsNotHeldToIt() {
            answers("SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k AND u.k < 10) OR k > 4000", 1009);
        }

        @Test
        void testLEFTJOINIsNotHeldToIt() {
            answers("SELECT t.k FROM t LEFT JOIN u ON t.k = u.k", 5000);
        }

        @Test
        void testUNIONALLIsNotHeldToIt() {
            answers("SELECT k FROM t UNION ALL SELECT k FROM u", 10000);
        }

        @Test
        void testUNIONIsNotHeldToIt() {
            answers("SELECT k FROM t UNION SELECT k FROM u", 5000);
        }

        @Test
        void testAManyToManyJoinIsNamingTheJoin() {
            // Each of 5,000 rows matches about 1,667: far past 1,000 extra pairs.
            failsWith(engine.execute("SELECT a.k FROM t a JOIN t b ON a.g = b.g"), Kind.LIMIT,
                    "INNER JOIN exceeds maxOutputRows");
        }

        // Built on its smaller left side, the join counts the pairs past one for each right row.
        @Test
        void testAManyToManyJoinBuiltOnItsLeftSideIs() {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 100; i++) {
                rows.add(Map.of("g", (long) (i % 3)));
            }
            ok(engine.register("s", ok(Table.rows("s", rows))));
            failsWith(engine.execute("SELECT s.g FROM s JOIN t ON s.g = t.g"), Kind.LIMIT,
                    "INNER JOIN exceeds maxOutputRows");
        }

        @Test
        void testACrossJoinIsNamingIt() {
            failsWith(engine.execute("SELECT a.k FROM t a CROSS JOIN t b"), Kind.LIMIT,
                    "CROSS JOIN exceeds maxOutputRows");
        }
    }

    // One hot key: every row of a meets every row of b, 36 million pairs, and the residual rejects all of them.
    @Nested
    class AJoinResidualThatRejectsEveryPair {

        private static final Map<String, String> QUERIES = Map.of(
                "inner", "SELECT COUNT(*) AS n FROM a JOIN b ON a.k = b.k AND a.v > b.v + 50000",
                "left", "SELECT COUNT(*) AS n FROM a LEFT JOIN b ON a.k = b.k AND a.v > b.v + 50000",
                "semi", "SELECT COUNT(*) AS n FROM a SEMI JOIN b ON a.k = b.k AND a.v > b.v + 50000",
                "anti", "SELECT COUNT(*) AS n FROM a ANTI JOIN b ON a.k = b.k AND a.v > b.v + 50000");

        private static Table side(final String name) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 6000; i++) {
                rows.add(Map.of("k", 1L, "v", (long) i));
            }
            return ok(Table.rows(name, rows));
        }

        private SQLEngine open(final EngineOptions.Builder builder) {
            final var engine = ok(SQLEngine.open(builder.directory(directory).memory(1L << 30).build()));
            ok(engine.register("a", side("a")));
            ok(engine.register("b", side("b")));
            return engine;
        }

        private void stops(final String name) throws IOException {
            try (var engine = open(EngineOptions.builder().maxJoinPairs(1_000_000L))) {
                failsWith(engine.execute(QUERIES.get(name)), Kind.LIMIT, "maxJoinPairs");
            }
            assertEquals(0, spilled());
        }

        /**
         * The query answers a deadline within twice it: the deadline is a quarter of the query's own run time,
         * measured first, so a probe that never checks the deadline takes about four times it and fails.
         */
        private void answers(final String name) throws IOException {
            final var sql = QUERIES.get(name);
            try (var engine = open(EngineOptions.builder().unbounded(true))) {
                final var work = System.nanoTime();
                ok(engine.execute(sql));
                final var timeout = Duration.ofNanos(System.nanoTime() - work).dividedBy(4);
                assertTrue(timeout.compareTo(Duration.ofMillis(50)) > 0,
                        "the query must run long enough to measure: " + sql);
                final var watch = System.nanoTime();
                failsWith(engine.execute(sql, ScanOptions.defaults(), timeout), Kind.TIMEOUT);
                final var elapsed = Duration.ofNanos(System.nanoTime() - watch);
                assertTrue(elapsed.compareTo(timeout.multipliedBy(2)) < 0, sql + " took " + elapsed);
            }
            assertEquals(0, spilled());
        }

        @Test
        void testAInnerJoinStopsAtMaxJoinPairs() throws IOException {
            stops("inner");
        }

        @Test
        void testAInnerJoinAnswersItsDeadline() throws IOException {
            answers("inner");
        }

        @Test
        void testALeftJoinStopsAtMaxJoinPairs() throws IOException {
            stops("left");
        }

        @Test
        void testALeftJoinAnswersItsDeadline() throws IOException {
            answers("left");
        }

        @Test
        void testASemiJoinStopsAtMaxJoinPairs() throws IOException {
            stops("semi");
        }

        @Test
        void testASemiJoinAnswersItsDeadline() throws IOException {
            answers("semi");
        }

        @Test
        void testAAntiJoinStopsAtMaxJoinPairs() throws IOException {
            stops("anti");
        }

        @Test
        void testAAntiJoinAnswersItsDeadline() throws IOException {
            answers("anti");
        }
    }
}
