package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CTEs: first the tests that read no file. Two of them name Parquet files and fail before any file is read. The tests
 * that read a file are in {@link ParquetFiles}; in-memory tests of the same features follow, then column lists that
 * keep a decimal's scale, and CTEs and views planned as subqueries.
 */
class CTETests {

    private static final String A = "a.parquet";
    private static final String B = "b.parquet";

    private SQLEngine engine;

    // A table of a non-null id and a non-null name, the id prefixed.
    static Table t(final List<Long> ids, final String prefix) {
        final var names = ids.stream().map(id -> prefix + id).toList();
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64, ids, false)),
                ok(StringColumn.of("name", names, false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false),
                        Field.of("name", DataType.STRING, false)))));
    }

    // Writes table to a Parquet file at path: the absolute path of the file written.
    static String parquet(final Path path, final Table table) {
        ok(new ParquetWriter(ParquetOptions.defaults()).write(new LocalStorage(), Location.file(path.toString()),
                table));
        return path.toString();
    }

    static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", t(List.of(1L, 2L, 3L), "a")));
        ok(engine.register("u", t(List.of(2L, 3L, 4L), "b")));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Map<String, Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows();
    }

    // CTE names

    @Test
    void testARepeatedCTENameIsRejected() {
        failsWith(engine.execute("WITH x AS (SELECT id FROM '" + A + "'), X AS (SELECT id FROM '" + B + "') "
                + "SELECT * FROM x"), Kind.INVALID, "Duplicate CTE name");
    }

    @Test
    void testACTENeverChangesTheCatalog() {
        final var readOnly = ok(SQLEngine.open(EngineOptions.defaults()));
        try {
            ok(readOnly.register("accounts", t(List.of(1L), "a")));
            ok(readOnly.execute("WITH accounts AS (SELECT 9 AS id, 9 AS name) SELECT * FROM accounts"));
            failsWith(readOnly.execute("WITH accounts AS (SELECT 9 AS id, 9 AS name), "
                    + "accounts AS (SELECT 0 AS id) SELECT * FROM accounts"), Kind.INVALID, "Duplicate CTE name");
            assertEquals(List.of(row("id", 1L, "name", "a1")), ok(readOnly.execute("SELECT * FROM accounts")).rows());
            assertEquals(List.of("accounts"), readOnly.tables());
        } finally {
            readOnly.close();
        }
    }

    // In memory

    @Test
    void testTheMessages() {
        assertEquals("Duplicate CTE name: X", failsWith(engine.execute(
                "WITH x AS (SELECT 1 AS n), X AS (SELECT 2 AS n) SELECT * FROM x"), Kind.INVALID).message());
        assertEquals("Table x has 2 columns but 3 column aliases were given", failsWith(engine.execute(
                "WITH x(p, q, r) AS (SELECT id, name FROM t) SELECT * FROM x"), Kind.INVALID).message());
        assertEquals("Table x has 2 columns but 3 column aliases were given", failsWith(engine.execute(
                "WITH X(p, q, r) AS (SELECT id, name FROM t) SELECT * FROM x"), Kind.INVALID).message());
    }

    @Test
    void testAShortColumnListRenamesTheFirstColumnsOnly() {
        // A column list shorter than the body renames the first columns only, in a CTE and in a view.
        final var fixture = JoinTests.correctness(EngineOptions.builder().readOnly(false).build());
        try {
            assertEquals(List.of(List.of(1L, "Alice"), List.of(2L, "Bob")), JoinTests.values(fixture,
                    "WITH c(a) AS (SELECT id, name FROM t) SELECT a, name FROM c WHERE a < 3 ORDER BY a"));
            ok(fixture.execute("CREATE VIEW v(a) AS SELECT id, name FROM t"));
            final var view = ok(fixture.execute("SELECT * FROM v ORDER BY a LIMIT 2"));
            assertEquals(List.of("a", "name"), view.schema().names());
            assertEquals(List.of(List.of(1L, "Alice"), List.of(2L, "Bob")), JoinTests.values(fixture,
                    "SELECT * FROM v ORDER BY a LIMIT 2"));
        } finally {
            fixture.close();
        }
    }

    @Test
    void testACTEBodyQualifiesUnderItsName() {
        final var result = ok(engine.execute("WITH x AS (SELECT id, name FROM t) SELECT x.name FROM x WHERE x.id > 1"));
        assertEquals(List.of("name"), result.schema().names());
        assertEquals(List.of(row("name", "a2"), row("name", "a3")), result.rows());
    }

    @Test
    void testACTESelectStarKeepsBareNamesAndNullability() {
        final var result = ok(engine.execute("WITH x AS (SELECT * FROM t) SELECT * FROM x"));
        assertEquals(List.of("id", "name"), result.schema().names());
        assertFalse(result.schema().fields().getFirst().nullable());
        assertEquals(3, result.size());
    }

    @Test
    void testALaterCTEReadsAnEarlierOne() {
        assertEquals(List.of(row("id", 2L), row("id", 3L)), rows(
                "WITH x AS (SELECT id, name FROM t), y AS (SELECT id FROM x WHERE id > 1) SELECT * FROM y"));
        assertEquals(List.of(row("n", 20L)), rows("WITH a AS (SELECT 1 AS n), b AS (SELECT n + 1 AS n FROM a), "
                + "c AS (SELECT n * 10 AS n FROM b) SELECT * FROM c"));
    }

    @Test
    void testACTEJoinsItselfUnderTwoAliases() {
        final var result = ok(engine.execute(
                "WITH x AS (SELECT id, name FROM t) SELECT p.name, q.name FROM x p JOIN x q ON p.id = q.id"));
        assertEquals(List.of("name", "name_1"), result.schema().names());
        assertEquals(3, result.size());
        assertEquals(row("name", "a1", "name_1", "a1"), result.rows().getFirst());
    }

    @Test
    void testACTEJoinsATable() {
        final var result = ok(engine.execute(
                "WITH x AS (SELECT id, name FROM t) SELECT x.name, u.name FROM x JOIN u ON x.id = u.id"));
        assertEquals(List.of("name", "name_1"), result.schema().names());
        assertEquals(List.of(row("name", "a2", "name_1", "b2"), row("name", "a3", "name_1", "b3")),
                result.rows());
    }

    @Test
    void testAColumnListRenamesTheCTEColumns() {
        assertEquals(List.of(row("p", 2L, "q", "a2")),
                rows("WITH x(p, q) AS (SELECT id, name FROM t) SELECT x.p, x.q FROM x WHERE x.p = 2"));
    }

    @Test
    void testACTEShadowsATableOnlyForThatQuery() {
        assertEquals(List.of(row("id", 102L), row("id", 103L), row("id", 104L)),
                rows("WITH t AS (SELECT id + 100 AS id FROM u) SELECT id FROM t ORDER BY id"));
        assertEquals(List.of(row("id", 1L), row("id", 2L), row("id", 3L)), rows("SELECT id FROM t"));
        assertEquals(List.of("t", "u"), engine.tables());
    }

    @Test
    void testACTEReadsTheOuterTableOfItsOwnName() {
        // A CTE is not in scope in its own body: x is the table x, which does not exist.
        assertEquals("Table not found: x", failsWith(engine.execute("WITH x AS (SELECT * FROM x) SELECT * FROM x"),
                Kind.MISSING).message());
    }

    @Test
    void testAnUnreadCTEIsNeitherPlannedNorRun() {
        // An unread CTE is never planned, as DuckDB has it.
        assertEquals(List.of(row("n", 1L)), rows("WITH x AS (SELECT * FROM nope) SELECT 1 AS n"));
        assertEquals(List.of(row("n", 1L)), rows("WITH x AS (SELECT 1 AS n), y AS (SELECT * FROM nope) SELECT n "
                + "FROM x"));
        try (var batches = engine.stream("WITH x AS (SELECT * FROM nope) SELECT 1 AS n")) {
            assertEquals(List.of(row("n", 1L)), ok(batches.toList().getFirst()).rows());
        }
        assertEquals(List.of(row("n", 1L)), rows("WITH x AS (SELECT zz FROM t) SELECT 1 AS n"));
        assertEquals(List.of(row("n", 1L)), rows("WITH x(a, b) AS (SELECT id FROM t) SELECT 1 AS n"));
        assertEquals(List.of(row("n", 1L)), rows("WITH x AS (SELECT * FROM 'nope.csv') SELECT 1 AS n"));
        assertEquals(List.of(row("n", 1L)), rows("WITH x AS (SELECT * FROM nope), y AS (SELECT * FROM x) "
                + "SELECT 1 AS n"));
        // Nor run, nor a CTE it reads twice.
        assertEquals(List.of(row("n", 1L)), rows("WITH a AS (SELECT 1/0 AS z), b AS (SELECT * FROM a x, a y) "
                + "SELECT 1 AS n"));
    }

    @Test
    void testACTEIsReadInASubquery() {
        assertEquals(List.of(row("id", 2L), row("id", 3L)),
                rows("WITH x AS (SELECT id FROM t) SELECT id FROM u WHERE id IN (SELECT id FROM x)"));
    }

    @Test
    void testACTEKeepsTheNamesOfItsBody() {
        // Its repeated names numbered, as a derived table's.
        assertEquals(List.of(row("id", 2L, "id_1", 2L), row("id", 3L, "id_1", 3L)),
                rows("WITH x AS (SELECT t.id, u.id FROM t JOIN u ON t.id = u.id) SELECT * FROM x"));
        assertEquals(List.of(row("n", 1L), row("n", 2L)),
                rows("WITH x AS (SELECT 1 AS n UNION ALL SELECT 2) SELECT n FROM x"));
        assertEquals(List.of(row("id", 3L)),
                rows("WITH x AS (SELECT id FROM t ORDER BY id DESC LIMIT 1) SELECT * FROM x"));
        assertEquals(List.of(), rows("WITH x AS (SELECT id FROM t WHERE id > 5) SELECT * FROM x"));
    }

    @Test
    void testACTEOverAJoinNumbersARepeatedName() {
        // A body's repeated name is numbered, as a derived table numbers it.
        assertEquals(List.of(row("id", 2L, "name", "a2", "id_1", 2L, "name_1", "b2"),
                row("id", 3L, "name", "a3", "id_1", 3L, "name_1", "b3")),
                rows("WITH x AS (SELECT * FROM t JOIN u ON t.id = u.id) SELECT * FROM x"));
    }

    // Column lists and a decimal's scale

    @Test
    void testAColumnListKeepsADecimalsScale() {
        // Renaming keeps precision and scale, so 1.50 reads 1.50.
        final var result = ok(engine.execute("WITH x(p) AS (SELECT 1.50 AS d) SELECT p, p + 1 AS q FROM x"));
        assertEquals(DataType.DECIMAL, result.schema().fields().getFirst().type());
        assertEquals("1.50", String.valueOf(result.rows().getFirst().get("p")));
        assertEquals("2.50", String.valueOf(result.rows().getFirst().get("q")));
        assertTrue(result.schema().fields().getFirst().nullable());
    }

    /**
     * CTEs and views are planned as subqueries.
     */
    @Nested
    class CTEsAndViewsArePlannedAsSubqueries {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.builder().readOnly(false).build());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testAnUnreferencedCTEIsNeverRun() {
            final var query = "WITH x AS (SELECT 1/0 AS z) SELECT 1 AS one";
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture, query));
            try (var batches = fixture.stream(query)) {
                final var all = batches.toList();
                assertEquals(1, all.size());
                assertEquals(1, ok(all.getFirst()).size());
            }
        }

        @Test
        void testAViewsUnreadCTEIsNotChecked() {
            // A view's unread CTE is neither planned nor run, as a query's is.
            ok(fixture.execute("CREATE VIEW v AS WITH x AS (SELECT * FROM nope) SELECT 1 AS n"));
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture, "SELECT * FROM v"));
            ok(fixture.execute("CREATE VIEW w AS WITH x AS (SELECT 1/0 AS z) SELECT 1 AS n"));
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture, "SELECT n FROM w"));
        }

        // Planned at each reference, each level would double the plan: 2^20 scans for the last. Each is computed
        // once instead.
        @Test
        @Timeout(value = 5, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
        void testAChainOfCTEsEachReadingTheLastTwice() {
            final var ctes = new ArrayList<String>(List.of("c0 AS (SELECT 1 AS n)"));
            for (var i = 1; i <= 20; i++) {
                ctes.add("c" + i + " AS (SELECT x.n + y.n AS n FROM c" + (i - 1) + " x, c" + (i - 1) + " y)");
            }
            assertEquals(List.of(List.of(1L << 20)),
                    JoinTests.values(fixture, "WITH " + String.join(", ", ctes) + " SELECT n FROM c20"));
        }

        @Test
        @Timeout(value = 5, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
        void testAChainOfViewsEachReadingTheLastTwice() {
            ok(fixture.execute("CREATE VIEW v0 AS SELECT 1 AS n"));
            for (var i = 1; i <= 20; i++) {
                ok(fixture.execute("CREATE VIEW v" + i + " AS SELECT x.n + y.n AS n FROM v" + (i - 1) + " x, v"
                        + (i - 1) + " y"));
            }
            assertEquals(List.of(List.of(1L << 20)), JoinTests.values(fixture, "SELECT n FROM v20"));
        }

        @Test
        void testACTEReadTwiceIsHeldWithinTheMaterializationCaps() {
            // Spilling off: with it on, a held result spills and no materialization cap applies.
            final var engine = ok(SQLEngine.open(EngineOptions.builder().threshold(0).maxMaterializedRows(3L).build()));
            try {
                ok(engine.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("n", DataType.INT64,
                        List.of(1L, 2L, 3L, 4L, 5L), false))), new Schema(List.of(
                                Field.of("n", DataType.INT64,
                                        false)))))));
                assertEquals(List.of(row("k", 5L)), ok(engine.execute(
                        "WITH c AS (SELECT n FROM t) SELECT COUNT(*) AS k FROM c")).rows());
                // A projection over one table is planned again at each reference, so nothing is held; a CTE with
                // other work is held, within the caps.
                assertEquals(List.of(row("k", 25L)), ok(engine.execute(
                        "WITH c AS (SELECT n FROM t) SELECT COUNT(*) AS k FROM c x, c y")).rows());
                failsWith(engine.execute("WITH c AS (SELECT DISTINCT n FROM t) SELECT COUNT(*) AS k FROM c x, c y"),
                        Kind.LIMIT, "The result of c");
            } finally {
                engine.close();
            }
        }

        @Test
        void testACTEReadTwiceTakesEachReferencesColumnList() {
            // The shared result is renamed by each reference's own list.
            assertEquals(List.of(List.of(1L, "Alice", 1L, "Alice")), JoinTests.values(fixture,
                    "WITH c AS (SELECT id, name FROM t) SELECT * FROM c x(p, q) JOIN c y ON x.p = y.id WHERE p = 1"));
        }

        @Test
        void testACTEReadTwiceStreams() {
            try (var batches = fixture.stream("WITH c AS (SELECT id FROM t WHERE id < 3) "
                    + "SELECT x.id FROM c x JOIN c y ON x.id = y.id ORDER BY x.id")) {
                assertEquals(List.of(row("id", 1L), row("id", 2L)),
                        batches.flatMap(batch -> ok(batch).rows().stream()).toList());
            }
        }
    }

    /**
     * The CTE tests that read a file: two Parquet files of the table {@link CTETests#t}.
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
            a = parquet(directory.resolve("a.parquet"), t(List.of(1L, 2L, 3L), "a"));
            b = parquet(directory.resolve("b.parquet"), t(List.of(2L, 3L, 4L), "b"));
            files = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
        }

        @AfterEach
        void teardown() {
            files.close();
        }

        private Table query(final String sql) {
            return ok(files.execute(sql));
        }

        private List<Object> ids(final String sql) {
            return query(sql).column("id").value().orElseThrow().values();
        }

        // CTE names

        @Test
        void testACTEShadowsARegisteredFileOfTheSameName() {
            ok(files.register("t", Location.file(a)));
            assertEquals(List.of(102L, 103L, 104L),
                    ids("WITH t AS (SELECT id + 100 AS id FROM '" + b + "') SELECT id FROM t ORDER BY id"));
            // The file is back afterwards.
            assertEquals(List.of(1L, 2L, 3L), ids("SELECT id FROM t ORDER BY id"));
        }

        // CTE materialization

        @Test
        void testARECURSIVECTEThatDoesNotReadItselfIsACTE() {
            final var recursive = query("WITH RECURSIVE t AS (SELECT id, name FROM '" + a + "') SELECT * FROM t");
            assertEquals(query("SELECT id, name FROM '" + a + "'").rows(), recursive.rows());
        }

        @Test
        void testCTEOverAFileBodyLoadsAndQualifies() {
            final var result = query("WITH t AS (SELECT id, name FROM '" + a
                    + "') SELECT t.name FROM t WHERE t.id > 1");
            assertEquals(List.of("name"), result.schema().names());
            assertEquals(List.of(row("name", "a2"), row("name", "a3")), result.rows());
        }

        @Test
        void testCTESELECTStarKeepsBareColumnNames() {
            final var result = query("WITH t AS (SELECT * FROM '" + a + "') SELECT * FROM t");
            assertEquals(List.of("id", "name"), result.schema().names());
            assertEquals(3, result.size());
        }

        @Test
        void testALaterCTECanReferenceAnEarlierOne() {
            assertEquals(List.of(row("id", 2L), row("id", 3L)), query("WITH t AS (SELECT id, name FROM '" + a
                    + "'), u AS (SELECT id FROM t WHERE id > 1) SELECT * FROM u").rows());
        }

        @Test
        void testSelfJoinOfACTEUnderTwoAliases() {
            final var result = query("WITH t AS (SELECT id, name FROM '" + a
                    + "') SELECT x.name, y.name FROM t x JOIN t y ON x.id = y.id");
            assertEquals(List.of("name", "name_1"), result.schema().names());
            assertEquals(3, result.size());
            assertEquals(row("name", "a1", "name_1", "a1"), result.rows().getFirst());
        }

        @Test
        void testCTEJoinedToAFile() {
            final var result = query("WITH t AS (SELECT id, name FROM '" + a + "') SELECT t.name, b.name FROM t JOIN '"
                    + b + "' b ON t.id = b.id");
            assertEquals(List.of("name", "name_1"), result.schema().names());
            assertEquals(List.of(row("name", "a2", "name_1", "b2"), row("name", "a3", "name_1", "b3")),
                    result.rows());
        }

        @Test
        void testWITHTPQRenamesTheCTEColumns() {
            assertEquals(List.of(row("p", 2L, "q", "a2")), query("WITH t(p, q) AS (SELECT id, name FROM '" + a
                    + "') SELECT t.p, t.q FROM t WHERE t.p = 2").rows());
        }

        @Test
        void testACTEShadowsARegisteredTableOnlyForThatQuery() {
            ok(files.register("t", t(List.of(99L), "real")));
            // The CTE, not the real table.
            assertEquals(List.of(1L, 2L, 3L),
                    ids("WITH t AS (SELECT id, name FROM '" + a + "') SELECT id FROM t ORDER BY id"));
            // The registered table restored.
            assertEquals(List.of(row("id", 99L)), query("SELECT id FROM t").rows());
        }

        // subquery in FROM

        @Test
        void testSubqueryAliasQualifiesItsColumns() {
            assertEquals(List.of(row("name", "a2"), row("name", "a3")),
                    query("SELECT s.name FROM (SELECT id, name FROM '" + a + "') s WHERE s.id > 1").rows());
        }

        @Test
        void testSubqueryJoinedToAFile() {
            final var result = query("SELECT s.name, b.name FROM (SELECT id, name FROM '" + a + "') s JOIN '" + b
                    + "' b ON s.id = b.id");
            assertEquals(List.of("name", "name_1"), result.schema().names());
            assertEquals(2, result.size());
        }
    }
}
