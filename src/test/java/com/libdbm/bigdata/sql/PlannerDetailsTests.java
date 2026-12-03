package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.CTETests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Planner details, over an engine with a local mount: join conditions, HAVING and GROUP BY, unknown columns and
 * aggregates in WHERE, over registered tables (the file test is in {@link FileTests}). Then logical schemas over joins,
 * DISTINCT slots over derived inputs and ORDER BY binding, over the correctness fixture
 * ({@link JoinTests#correctness}).
 */
class PlannerDetailsTests {

    @TempDir
    Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).mounts(List.of(new Mount(
                new LocalStorage(), Location.file(directory.toAbsolutePath().toString())))).build()));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("a", 1L, "b", 2L), row("a", 1L, "b", 3L),
                row("a", 2L, "b", 4L))))));
        ok(engine.register("s", ok(Table.rows("s", List.of(row("a", 1L, "c", 5L), row("a", 9L, "c", 6L))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Map<String, Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows();
    }

    @Test
    void testAJoinConditionWithAnUnknownQualifierIsInvalid() {
        failsWith(engine.execute("SELECT * FROM t JOIN s ON t.a = x.a"), Kind.INVALID, "x");
    }

    @Test
    void testHAVINGWithoutGROUPBYAggregatesTheWholeInput() {
        assertEquals(List.of(row("n", 3L)), rows("SELECT COUNT(*) AS n FROM t HAVING COUNT(*) > 1"));
        failsWith(engine.execute("SELECT a FROM t HAVING a > 1"), Kind.INVALID, "GROUP BY");
    }

    @Test
    void testGROUPBYMatchesFunctionCaseQualifiersAndAliases() {
        assertEquals(List.of(row("k", "1", "n", 2L), row("k", "2", "n", 1L)),
                rows("SELECT UPPER(CAST(a AS VARCHAR)) AS k, COUNT(*) AS n FROM t GROUP BY upper(CAST(a AS VARCHAR)) "
                        + "ORDER BY k"));
        assertEquals(List.of(row("a", 1L, "n", 2L), row("a", 2L, "n", 1L)),
                rows("SELECT t.a, COUNT(*) AS n FROM t GROUP BY a ORDER BY a"));
        assertEquals(List.of(row("x", 1L, "n", 2L), row("x", 2L, "n", 1L)),
                rows("SELECT a AS x, COUNT(*) AS n FROM t GROUP BY x ORDER BY x"));
    }

    @Test
    void testCOUNTDISTINCTKeyUnderGROUPBYKey() {
        assertEquals(List.of(row("a", 1L, "n", 1L), row("a", 2L, "n", 1L)),
                rows("SELECT a, COUNT(DISTINCT a) AS n FROM t GROUP BY a ORDER BY a"));
    }

    @Test
    void testAnUnknownColumnIsReportedAsUnknown() {
        for (final var sql : List.of("SELECT * FROM t WHERE nope IN (1, 2)", "SELECT * FROM t WHERE nope = 1",
                "SELECT * FROM t WHERE 1 IN (nope)")) {
            failsWith(engine.execute(sql), Kind.INVALID, "Unknown column: nope");
        }
    }

    @Test
    void testAnAggregateInWHEREPointsToHAVING() {
        failsWith(engine.execute("SELECT * FROM t WHERE SUM(a) > 1"), Kind.INVALID, "HAVING");
    }

    /**
     * Logical schemas over joins; the set-operation test is in {@link SetOperationTests}.
     */
    @Nested
    class LogicalSchemasOverJoins {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testABareGROUPBYOverAJoin() {
            for (final var sql : List.of(
                    "SELECT dept, COUNT(*) FROM t JOIN u ON t.id = u.tid GROUP BY dept ORDER BY dept",
                    "SELECT dept, COUNT(*) FROM t, u WHERE t.id = u.tid GROUP BY dept ORDER BY dept",
                    "SELECT dept AS d, COUNT(*) FROM t JOIN u ON t.id = u.tid GROUP BY d ORDER BY d")) {
                assertEquals(List.of(List.of("Eng", 2L), List.of("Sales", 1L)), JoinTests.values(fixture, sql), sql);
            }
        }

        @Test
        void testMixedDISTINCTAndPlainAggregatesOverAJoin() {
            assertEquals(List.of(List.of(2L, 3L)), JoinTests.values(fixture,
                    "SELECT COUNT(DISTINCT tag), COUNT(*) FROM t JOIN u ON t.id = u.tid"));
        }

        @Test
        void testABareColumnBothSidesHaveIsStillAmbiguous() {
            failsWith(fixture.execute("SELECT id FROM t JOIN u ON t.id = u.tid"), Kind.INVALID, "Ambiguous");
        }
    }

    /**
     * DISTINCT slots over derived inputs.
     */
    @Nested
    class DISTINCTSlotsOverDerivedInputs {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testADerivedTableACTEAndAUnionKeepNumericSlotsNumeric() {
            for (final var sql : List.of(
                    "SELECT COUNT(DISTINCT x), SUM(y) FROM (SELECT age AS x, salary AS y FROM t) s",
                    "WITH c AS (SELECT age AS x, salary AS y FROM t) SELECT COUNT(DISTINCT x), SUM(y) FROM c",
                    "SELECT COUNT(DISTINCT x), SUM(y) FROM (SELECT age AS x, salary AS y FROM t UNION ALL "
                            + "SELECT age, salary FROM t WHERE id = 1) s")) {
                assertEquals(4L, JoinTests.values(fixture, sql).getFirst().getFirst(), sql);
            }
            assertEquals(List.of(List.of(4L, 215600.5)), JoinTests.values(fixture,
                    "SELECT COUNT(DISTINCT x), SUM(y) FROM (SELECT age AS x, salary AS y FROM t) s"));
        }

        @Test
        void testADECIMALSlotKeepsItsScaleThroughTheUnion() {
            final var row = JoinTests.values(fixture, "SELECT COUNT(DISTINCT x), SUM(p) FROM "
                    + "(SELECT age AS x, CAST(salary AS DECIMAL(10,2)) AS p FROM t) s").getFirst();
            assertEquals("4|215600.50", row.getFirst() + "|" + row.getLast());
        }

        @Test
        void testGroupedWithTwoDISTINCTAggregatesOfDifferentTypes() {
            assertEquals(List.of(List.of("Eng", 2L, 2L, 80000.0), List.of("HR", 1L, 1L, 65000.0),
                    List.of("Sales", 1L, 1L, 600.5), Arrays.asList(null, 0L, 0L, null)),
                    JoinTests.values(fixture,
                            "SELECT d, COUNT(DISTINCT a), COUNT(DISTINCT n), MAX(s) FROM (SELECT dept AS d, age AS a, "
                                    + "name AS n, salary AS s FROM t) q GROUP BY d ORDER BY d"));
        }
    }

    /**
     * ORDER BY binds to SELECT outputs.
     */
    @Nested
    class ORDERBYBindsToSELECTOutputs {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testAKeyThatBindsToNoColumnFailsAtPlanTime() {
            failsWith(fixture.execute("SELECT id FROM t ORDER BY zz.id"), Kind.INVALID, "Unknown column: zz.id");
            failsWith(fixture.execute("SELECT id FROM t ORDER BY nope"), Kind.INVALID, "Unknown column: nope");
        }
    }
}
