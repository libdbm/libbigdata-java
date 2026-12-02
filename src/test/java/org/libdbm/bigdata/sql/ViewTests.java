package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Mount;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.CTETests.row;
import static org.libdbm.bigdata.sql.CTETests.t;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Views. The first tests read no rows of a file, though several name a CSV file in a view's body, which exists as a
 * view is checked when created. The tests that read a Parquet file are in {@link ParquetFiles}; in-memory tests of
 * the same features follow, then further forms: a view in a scalar subquery, a view bound to the catalog, a WITH in
 * a view's body and a column list over a decimal.
 */
class ViewTests {

    private static final String A = "a.csv";
    private static final String B = "b.csv";

    @TempDir
    Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() throws IOException {
        Files.writeString(directory.resolve(A), "id\n1\n");
        Files.writeString(directory.resolve(B), "id\n2\n");
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false)
                .mounts(List.of(new Mount(new LocalStorage(), Location.file(directory.toString())))).build()));
        ok(engine.register("t", t(List.of(1L, 2L, 3L), "a")));
        ok(engine.register("u", t(List.of(2L, 3L, 4L), "b")));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<Map<String, Object>> rows(final String sql) {
        return query(sql).rows();
    }

    // The one-row status a CREATE or DROP gives.
    private String status(final String sql) {
        final var result = query(sql);
        assertEquals(List.of("result"), result.schema().names());
        assertEquals(DataType.STRING, result.schema().fields().getFirst().type());
        return (String) result.rows().getFirst().get("result");
    }

    @Test
    void testDuplicateCREATEWithoutORREPLACEThrows() {
        ok(engine.execute("CREATE VIEW v AS (SELECT id FROM '" + A + "')"));
        failsWith(engine.execute("CREATE VIEW v AS (SELECT id FROM '" + B + "')"), Kind.INVALID);
    }

    @Test
    void testDROPVIEWRemovesItReferencingItAfterwardsFails() {
        ok(engine.execute("CREATE VIEW v AS (SELECT id FROM '" + A + "')"));
        ok(engine.execute("DROP VIEW v"));
        failsWith(engine.execute("SELECT * FROM v"), Kind.MISSING);
    }

    @Test
    void testDROPVIEWAbsentThrowsIFEXISTSIsANoOp() {
        failsWith(engine.execute("DROP VIEW nope"), Kind.MISSING);
        ok(engine.execute("DROP VIEW IF EXISTS nope"));
    }

    @Test
    void testASelfReferentialViewIsRejectedAtReferenceTime() {
        // A view is checked when created, so this fails at CREATE.
        assertEquals("Table not found: r",
                failsWith(engine.execute("CREATE VIEW r AS (SELECT * FROM r)"), Kind.MISSING).message());
        failsWith(engine.execute("SELECT * FROM r"), Kind.MISSING);
    }

    @Test
    void testARegisteredTableShadowsAViewOfTheSameName() {
        // Over s, as t is registered here, and a view cannot take a registered table's name.
        ok(engine.execute("CREATE VIEW s AS (SELECT id FROM '" + A + "')"));
        ok(engine.register("s", t(List.of(99L), "real")));
        assertEquals(List.of(row("id", 99L)), rows("SELECT id FROM s"));
    }

    // In memory

    @Test
    void testTheStatusesAndMessages() {
        assertEquals("CREATE VIEW v", status("CREATE VIEW v AS (SELECT id, name FROM t)"));
        assertEquals("View already exists: v",
                failsWith(engine.execute("CREATE VIEW v AS SELECT 1"), Kind.INVALID).message());
        assertEquals("view exists: v", status("CREATE VIEW IF NOT EXISTS v AS SELECT 1"));
        assertEquals("view exists: v", status("CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT 2 AS z"));
        assertEquals("CREATE VIEW v", status("CREATE OR REPLACE VIEW v AS SELECT 2 AS z"));
        assertEquals("DROP VIEW V", status("DROP VIEW V"));
        assertEquals("View not found: v", failsWith(engine.execute("DROP VIEW v"), Kind.MISSING).message());
        assertEquals("view absent: v", status("DROP VIEW IF EXISTS v"));
        // A view is not a table.
        assertEquals(List.of("t", "u"), engine.tables());
    }

    @Test
    void testAViewIsReadWithAliasQualification() {
        ok(engine.execute("CREATE VIEW v AS (SELECT id, name FROM t)"));
        final var result = query("SELECT v.name FROM v WHERE v.id > 1");
        assertEquals(List.of("name"), result.schema().names());
        assertEquals(List.of(row("name", "a2"), row("name", "a3")), result.rows());
        assertEquals(List.of(row("id", 1L, "name", "a1"), row("id", 2L, "name", "a2"), row("id", 3L, "name", "a3")),
                rows("SELECT * FROM v"));
    }

    @Test
    void testAViewReadsAnotherViewAndItsColumnList() {
        ok(engine.execute("CREATE VIEW v AS SELECT id, name FROM t"));
        ok(engine.execute("CREATE OR REPLACE VIEW w(p) AS SELECT id FROM v WHERE id > 1"));
        assertEquals(List.of(row("p", 2L), row("p", 3L)), rows("SELECT p FROM w ORDER BY p"));
        ok(engine.execute("CREATE VIEW x(p, q) AS (SELECT id, name FROM t)"));
        assertEquals(List.of(row("p", 2L, "q", "a2")), rows("SELECT x.p, x.q FROM x WHERE x.p = 2"));
        // Checked when created.
        assertEquals("Table m has 1 columns but 2 column aliases were given",
                failsWith(engine.execute("CREATE VIEW m(a, b) AS SELECT 1"), Kind.INVALID).message());
    }

    @Test
    void testAViewPersistsAndIsReplaced() {
        ok(engine.execute("CREATE VIEW v AS (SELECT id, name FROM t)"));
        assertEquals(List.of(row("n", 3L)), rows("SELECT count(*) AS n FROM v"));
        assertEquals(List.of(row("id", 2L)), rows("SELECT id FROM v WHERE id = 2"));
        ok(engine.execute("CREATE OR REPLACE VIEW v AS (SELECT id, name FROM u)"));
        assertEquals(List.of(row("name", "b2")), rows("SELECT v.name FROM v WHERE v.id = 2"));
    }

    @Test
    void testAViewJoinsATableAndItself() {
        ok(engine.execute("CREATE VIEW v AS (SELECT id, name FROM t)"));
        final var joined = query("SELECT v.name, u.name FROM v JOIN u ON v.id = u.id");
        assertEquals(List.of("name", "name_1"), joined.schema().names());
        assertEquals(2, joined.size());
        final var self = query("SELECT x.name, y.name FROM v x JOIN v y ON x.id = y.id");
        assertEquals(List.of("name", "name_1"), self.schema().names());
        assertEquals(3, self.size());
        assertEquals(List.of(row("id", 2L), row("id", 3L)),
                rows("SELECT id FROM v WHERE id IN (SELECT id FROM v WHERE id > 1)"));
        assertEquals(List.of(row("n", 3L)), rows("WITH x AS (SELECT * FROM v) SELECT COUNT(*) AS n FROM x"));
    }

    /**
     * A view over a view over itself is an error.
     */
    @Test
    void testAViewOverAViewOverItselfIsAnError() {
        // Each view binds when created; a cycle can still be made by replacing a view another one reads.
        ok(engine.execute("CREATE VIEW a AS SELECT 1 AS x"));
        ok(engine.execute("CREATE VIEW b AS SELECT * FROM a"));
        ok(engine.execute("CREATE OR REPLACE VIEW a AS SELECT * FROM b"));
        failsWith(engine.execute("SELECT * FROM a"), Kind.INVALID, "Recursive view reference: a");
    }

    @Test
    void testViewCyclesAreRejected() {
        // A new view over itself names a table not yet there.
        assertEquals("Table not found: r",
                failsWith(engine.execute("CREATE VIEW r AS (SELECT * FROM r, '" + A + "')"), Kind.MISSING).message());
        failsWith(engine.execute("SELECT * FROM r"), Kind.MISSING);
        // The first of two mutual views names a view not yet there. Replacing the second to read the first is
        // checked over the view it replaces, so it is stored, and reading either fails, as in DuckDB 1.5.5; a
        // replacement that breaks the cycle reads again.
        assertEquals("Table not found: m2",
                failsWith(engine.execute("CREATE VIEW m1 AS SELECT * FROM m2"), Kind.MISSING).message());
        ok(engine.execute("CREATE VIEW m2 AS SELECT 1 AS n"));
        ok(engine.execute("CREATE VIEW m1 AS SELECT * FROM m2"));
        ok(engine.execute("CREATE OR REPLACE VIEW m2 AS SELECT * FROM m1"));
        assertEquals("Recursive view reference: m1",
                failsWith(engine.execute("SELECT * FROM m1"), Kind.INVALID).message());
        assertEquals("Recursive view reference: m2",
                failsWith(engine.execute("SELECT * FROM m2"), Kind.INVALID).message());
        ok(engine.execute("CREATE OR REPLACE VIEW m2 AS SELECT 2 AS n"));
        assertEquals(List.of(row("n", 2L)), rows("SELECT * FROM m1"));
        // A view replaced to read itself, the same.
        ok(engine.execute("CREATE VIEW s AS SELECT 1 AS n"));
        ok(engine.execute("CREATE OR REPLACE VIEW s AS SELECT * FROM s"));
        assertEquals("Recursive view reference: s",
                failsWith(engine.execute("SELECT * FROM s"), Kind.INVALID).message());
    }

    @Test
    void testAViewIsCheckedWhenCreatedAndWhenRead() {
        // Planned when created, as in PostgreSQL and DuckDB.
        assertEquals("Table not found: nope",
                failsWith(engine.execute("CREATE VIEW bad AS SELECT * FROM nope"), Kind.MISSING).message());
        failsWith(engine.execute("CREATE VIEW bad AS SELECT nope FROM t"), Kind.INVALID, "Unknown column: nope");
        failsWith(engine.execute("SELECT * FROM bad"), Kind.MISSING);
        // Planned, not executed: a failure in the data appears only on reading.
        ok(engine.execute("CREATE VIEW cast AS SELECT CAST(name AS INT) AS n FROM t"));
        failsWith(engine.execute("SELECT * FROM cast"), Kind.INVALID, "Could not convert");
        // A failed replacement keeps the view as it was.
        ok(engine.execute("CREATE VIEW kept AS SELECT id FROM t"));
        failsWith(engine.execute("CREATE OR REPLACE VIEW kept AS SELECT * FROM nope"), Kind.MISSING);
        assertEquals(List.of(row("id", 1L), row("id", 2L), row("id", 3L)), rows("SELECT * FROM kept"));
        // A referent dropped after creation still fails on reading.
        ok(engine.execute("CREATE VIEW v AS SELECT id FROM t"));
        ok(engine.execute("CREATE VIEW vw AS SELECT * FROM v"));
        ok(engine.execute("DROP VIEW v"));
        assertEquals("Table not found: v", failsWith(engine.execute("SELECT * FROM vw"), Kind.MISSING).message());
    }

    @Test
    void testViewNamesMatchInAnyCaseAndACTEShadowsAView() {
        ok(engine.execute("CREATE VIEW Vc AS SELECT 5 AS k"));
        assertEquals(List.of(row("k", 5L)), rows("SELECT * FROM vC"));
        assertEquals(List.of(row("z", 7L)), rows("WITH vc AS (SELECT 7 AS z) SELECT * FROM vc"));
    }

    @Test
    void testAReadOnlyEngineRefusesViewDDL() {
        final var readOnly = ok(SQLEngine.open(EngineOptions.defaults()));
        try {
            assertEquals("Access denied: DropViewStatement on a read-only engine",
                    failsWith(readOnly.execute("DROP VIEW IF EXISTS v"), Kind.DENIED).message());
        } finally {
            readOnly.close();
        }
    }

    // Further forms

    @Test
    void testAViewIsReadInAScalarSubquery() {
        // A scalar subquery over a view.
        ok(engine.execute("CREATE VIEW v AS SELECT id FROM t"));
        assertEquals(List.of(row("m", 3L)), rows("SELECT (SELECT MAX(id) FROM v) AS m"));
    }

    @Test
    void testAViewIsBoundToTheCatalogNotToTheQuerysCTEs() {
        // As standard SQL and DuckDB bind a view: the view's body reads the table t, never the query's CTE t.
        ok(engine.execute("CREATE VIEW lv AS SELECT id FROM t"));
        assertEquals(List.of(row("id", 1L), row("id", 2L), row("id", 3L)),
                rows("WITH t AS (SELECT 99 AS id) SELECT * FROM lv"));
    }

    @Test
    void testAViewBodyMayHaveAWITH() {
        // A WITH in a view's body. Its CTEs are the view's alone.
        ok(engine.execute("CREATE VIEW cv AS WITH t AS (SELECT 5 AS id) SELECT * FROM t"));
        assertEquals(List.of(row("id", 5L)), rows("SELECT * FROM cv"));
        assertEquals(List.of(row("c", 5L, "id", 1L), row("c", 5L, "id", 2L), row("c", 5L, "id", 3L)),
                rows("SELECT cv.id AS c, t.id FROM cv, t ORDER BY t.id"));
        assertEquals("Duplicate CTE name: A", failsWith(engine.execute(
                "CREATE VIEW dup AS WITH a AS (SELECT 1 AS n), A AS (SELECT 2 AS n) SELECT * FROM a"), Kind.INVALID)
                .message());
        // The body's CTEs are checked when created.
        failsWith(engine.execute("CREATE VIEW w AS WITH a AS (SELECT * FROM nope) SELECT * FROM a"), Kind.MISSING);
    }

    @Test
    void testAViewColumnListKeepsADecimalsScale() {
        // Renaming keeps precision and scale, so 2.50 reads 2.50.
        ok(engine.execute("CREATE VIEW dv(p) AS SELECT CAST(2.5 AS DECIMAL(5,2)) AS d"));
        final var result = query("SELECT p, p * 2 AS q FROM dv");
        assertEquals("2.50", String.valueOf(result.rows().getFirst().get("p")));
        assertEquals("5.00", String.valueOf(result.rows().getFirst().get("q")));
    }

    /**
     * A view body does not see the query's CTEs.
     */
    @Nested
    class AViewBodyDoesNotSeeTheQuerysCTEs {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.builder().readOnly(false).build());
            ok(fixture.execute("CREATE VIEW v AS SELECT id FROM t WHERE id < 3"));
            ok(fixture.execute("CREATE VIEW v2 AS SELECT id FROM v WHERE id > 1"));
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testACTENamedAsAViewANestedViewReads() {
            assertEquals(List.of(List.of(2L)),
                    JoinTests.values(fixture, "WITH v AS (SELECT 5 AS id) SELECT * FROM v2"));
        }

        @Test
        void testTheCTEStillShadowsTheTableTheQueryReads() {
            assertEquals(List.of(List.of(1L), List.of(2L), List.of(999L)), JoinTests.values(fixture,
                    "WITH t AS (SELECT 999 AS id) SELECT id FROM v UNION ALL SELECT id FROM t ORDER BY id"));
            assertEquals(List.of(List.of(5L)), JoinTests.values(fixture, "SELECT COUNT(*) FROM t"));
        }
    }

    /**
     * The view tests that read a file: two Parquet files of one table.
     */
    @Nested
    class ParquetFiles {

        @TempDir
        Path directory;

        private SQLEngine files;
        private String a;
        private String b;

        @BeforeEach
        void setup() {
            a = CTETests.parquet(directory.resolve("a.parquet"), t(List.of(1L, 2L, 3L), "a"));
            b = CTETests.parquet(directory.resolve("b.parquet"), t(List.of(2L, 3L, 4L), "b"));
            files = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()));
        }

        @AfterEach
        void teardown() {
            files.close();
        }

        private Table query(final String sql) {
            return ok(files.execute(sql));
        }

        private List<Map<String, Object>> rows(final String sql) {
            return query(sql).rows();
        }

        @Test
        void testCreateThenSelectWithAliasQualification() {
            query("CREATE VIEW v AS (SELECT id, name FROM '" + a + "')");
            final var result = query("SELECT v.name FROM v WHERE v.id > 1");
            assertEquals(List.of("name"), result.schema().names());
            assertEquals(List.of(row("name", "a2"), row("name", "a3")), result.rows());
        }

        @Test
        void testAViewBodyNeedsNoParentheses() {
            query("CREATE VIEW v AS SELECT id, name FROM '" + a + "'");
            query("CREATE OR REPLACE VIEW w(p) AS SELECT id FROM v WHERE id > 1");
            assertEquals(List.of(row("p", 2L), row("p", 3L)), rows("SELECT p FROM w ORDER BY p"));
        }

        @Test
        void testAViewPersistsAcrossSeparateStatements() {
            query("CREATE VIEW v AS (SELECT id, name FROM '" + a + "')");
            assertEquals(List.of(row("n", 3L)), rows("SELECT count(*) AS n FROM v"));
            assertEquals(List.of(row("id", 2L)), rows("SELECT id FROM v WHERE id = 2"));
        }

        @Test
        void testViewColumnAliasesCREATEVIEWVPQ() {
            query("CREATE VIEW v(p, q) AS (SELECT id, name FROM '" + a + "')");
            assertEquals(List.of(row("p", 2L, "q", "a2")), rows("SELECT v.p, v.q FROM v WHERE v.p = 2"));
        }

        @Test
        void testViewJoinedToAFile() {
            query("CREATE VIEW v AS (SELECT id, name FROM '" + a + "')");
            final var result = query("SELECT v.name, b.name FROM v JOIN '" + b + "' b ON v.id = b.id");
            assertEquals(List.of("name", "name_1"), result.schema().names());
            assertEquals(2, result.size());
        }

        @Test
        void testSelfJoinOfAViewUnderTwoAliases() {
            query("CREATE VIEW v AS (SELECT id, name FROM '" + a + "')");
            final var result = query("SELECT x.name, y.name FROM v x JOIN v y ON x.id = y.id");
            assertEquals(List.of("name", "name_1"), result.schema().names());
            assertEquals(3, result.size());
        }

        @Test
        void testViewReferencingAnotherView() {
            query("CREATE VIEW v AS (SELECT id, name FROM '" + a + "')");
            query("CREATE VIEW w AS (SELECT * FROM v)");
            final var result = query("SELECT * FROM w");
            assertEquals(List.of("id", "name"), result.schema().names());
            assertEquals(3, result.size());
        }

        @Test
        void testCREATEORREPLACESwapsTheDefinition() {
            query("CREATE VIEW v AS (SELECT id, name FROM '" + a + "')");
            query("CREATE OR REPLACE VIEW v AS (SELECT id, name FROM '" + b + "')");
            assertEquals(List.of(row("name", "b2")), rows("SELECT v.name FROM v WHERE v.id = 2"));
        }
    }
}
