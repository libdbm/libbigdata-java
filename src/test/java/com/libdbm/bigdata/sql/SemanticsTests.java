package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SQL semantics: the folding of set operations and the ORDER BY and LIMIT over them,
 * IS TRUE and IS FALSE, ORDER BY over expressions of unselected columns, NULLS FIRST and LAST, distinct names for
 * computed columns, and COALESCE into a string.
 */
class SemanticsTests {

    private SQLEngine engine;

    private static Table ints(final String name, final List<Long> values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of("n", DataType.INT64, values, false))),
                new Schema(List.of(Field.of("n", DataType.INT64, false)))));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("a", ints("a", List.of(1L, 2L, 3L))));
        ok(engine.register("b", ints("b", List.of(1L))));
        ok(engine.register("c", ints("c", List.of(2L))));
        ok(engine.register("u1", ints("u1", List.of(3L, 1L))));
        ok(engine.register("u2", ints("u2", List.of(2L, 4L))));
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L), false)),
                ok(ListColumn.of("amt", DataType.INT64, Arrays.asList(30L, null, 10L), true)),
                ok(ListColumn.of("flag", DataType.BOOLEAN, Arrays.asList(true, false, null), true))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("amt", DataType.INT64, true),
                        Field.of("flag", DataType.BOOLEAN, true)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Object> ns(final String sql) {
        return ok(engine.execute(sql)).column("n").value().orElseThrow().values();
    }

    private List<Object> sortedNs(final String sql) {
        final var out = new ArrayList<>(ns(sql));
        out.sort((x, y) -> Long.compare((Long) x, (Long) y));
        return out;
    }

    @Test
    void testEXCEPTChainsAreLeftAssociative() {
        // (a EXCEPT b) EXCEPT c = {3}, not a EXCEPT (b EXCEPT c) = {2, 3}.
        assertEquals(List.of(3L), sortedNs("SELECT n FROM a EXCEPT SELECT n FROM b EXCEPT SELECT n FROM c"));
    }

    @Test
    void testINTERSECTBindsTighterThanUNION() {
        // a UNION (b INTERSECT c) = {1, 2, 3}.
        assertEquals(List.of(1L, 2L, 3L), sortedNs("SELECT n FROM a UNION SELECT n FROM b INTERSECT SELECT n FROM c"));
    }

    @Test
    void testORDERBYAfterASetOperationSortsTheWholeResult() {
        assertEquals(List.of(1L, 2L, 3L, 4L), ns("SELECT n FROM u1 UNION SELECT n FROM u2 ORDER BY n"));
    }

    @Test
    void testORDERBYLIMITAfterASetOperationApplyToTheUnion() {
        assertEquals(List.of(4L, 3L), ns("SELECT n FROM u1 UNION SELECT n FROM u2 ORDER BY n DESC LIMIT 2"));
    }

    private List<Object> ids(final String sql) {
        return ok(engine.execute(sql)).column("id").value().orElseThrow().values();
    }

    private List<Object> sorted(final String sql) {
        final var out = new ArrayList<>(ids(sql));
        out.sort((x, y) -> Long.compare((Long) x, (Long) y));
        return out;
    }

    @Test
    void testISTRUEISFALSEAre2ValuedANULLIsNotTRUE() {
        assertEquals(List.of(1L), ids("SELECT id FROM t WHERE flag IS TRUE"));
        assertEquals(List.of(2L), ids("SELECT id FROM t WHERE flag IS FALSE"));
        assertEquals(List.of(2L, 3L), sorted("SELECT id FROM t WHERE flag IS NOT TRUE"));
        assertEquals(List.of(1L, 3L), sorted("SELECT id FROM t WHERE flag IS NOT FALSE"));
        // IS NULL and IS NOT NULL still work.
        assertEquals(List.of(3L), ids("SELECT id FROM t WHERE flag IS NULL"));
    }

    // A predicate's truth value, as the standard's <boolean test> reads it.
    @Test
    void testAPredicateISNOTTRUEOrFALSERuns() {
        assertEquals(List.of(2L, 3L), sorted("SELECT id FROM t WHERE id > 1 IS TRUE"));
        assertEquals(List.of(2L, 3L), sorted("SELECT id FROM t WHERE flag = TRUE IS NOT TRUE"));
        assertEquals(List.of(1L), ids("SELECT id FROM t WHERE flag = FALSE IS FALSE"));
        assertEquals(List.of(1L, 2L), sorted("SELECT id FROM t WHERE flag IS NULL IS NOT TRUE"));
        assertEquals(List.of(Arrays.asList(true, false, false)), ok(engine.execute("SELECT 1 = 1 IS TRUE AS a, "
                + "NULL = 1 IS TRUE AS b, 1 = 2 IS NOT FALSE AS c")).rows().stream()
                .map(row -> new ArrayList<>(row.values())).toList());
    }

    @Test
    void testORDERBYAUnaryCASECASTOverANonSelectedColumn() {
        assertEquals(List.of(3L, 2L, 1L), ids("SELECT id FROM t ORDER BY -id"));
        assertEquals(List.of(2L, 1L, 3L), ids("SELECT id FROM t ORDER BY CASE WHEN id=2 THEN 0 ELSE id END"));
        assertEquals(List.of(3L, 1L, 2L), ids("SELECT id FROM t ORDER BY CAST(amt AS DOUBLE)"));
    }

    @Test
    void testNULLSFIRSTLASTControlNullOrderingASCAndDESC() {
        assertEquals(List.of(2L, 3L, 1L), ids("SELECT id FROM t ORDER BY amt NULLS FIRST"));
        assertEquals(List.of(3L, 1L, 2L), ids("SELECT id FROM t ORDER BY amt NULLS LAST"));
        // DESC: the null placement does not depend on the direction.
        assertEquals(List.of(1L, 3L, 2L), ids("SELECT id FROM t ORDER BY amt DESC NULLS LAST"));
        assertEquals(List.of(2L, 1L, 3L), ids("SELECT id FROM t ORDER BY amt DESC NULLS FIRST"));
        // The default, as in DuckDB: NULLS LAST in both directions.
        assertEquals(List.of(3L, 1L, 2L), ids("SELECT id FROM t ORDER BY amt"));
        assertEquals(List.of(1L, 3L, 2L), ids("SELECT id FROM t ORDER BY amt DESC"));
    }

    @Test
    void testTwoUnaliasedComputedColumnsGetDistinctNames() {
        assertEquals(2, new HashSet<>(ok(engine.execute("SELECT n + 1, n * 10 FROM a")).schema().names()).size());
    }

    @Test
    void testCOALESCEIntoAStringRendersNonStringBranchesToString() {
        final var result = ok(engine.execute("SELECT COALESCE(CAST(amt AS VARCHAR), 'none') AS r FROM t"));
        assertEquals(DataType.STRING, result.schema().field("r").orElseThrow().type());
        assertTrue(result.column("r").value().orElseThrow().values().stream().allMatch(String.class::isInstance));
    }
}
