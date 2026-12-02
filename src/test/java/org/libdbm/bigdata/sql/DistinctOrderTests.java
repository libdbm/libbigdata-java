package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Table;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Under DISTINCT, an ORDER BY expression written as a select item sorts by that item, as in DuckDB.
 */
class DistinctOrderTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var rows = new ArrayList<Map<String, Object>>();
        final long[] a = {5, 3, 4, 2, 1};
        final String[] d = {"b", "a", "c", "a", "B"};
        for (var i = 0; i < a.length; i++) {
            rows.add(Map.of("a", a[i], "d", d[i]));
        }
        ok(engine.register("t", ok(Table.rows("t", rows))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testAnExpressionItemSortsByItsOutput() {
        final var table = ok(engine.execute("SELECT DISTINCT a % 3 FROM t ORDER BY a % 3 DESC"));
        assertEquals(List.of(2L, 1L, 0L), table.columns().getFirst().values());
    }

    @Test
    void testAFunctionItemSortsByItsOutput() {
        final var table = ok(engine.execute("SELECT DISTINCT UPPER(d) AS u FROM t ORDER BY upper(d)"));
        assertEquals(List.of("A", "B", "C"), table.column("u").value().orElseThrow().values());
    }

    @Test
    void testAnExpressionThatIsNotASelectItemIsStillRejected() {
        failsWith(engine.execute("SELECT DISTINCT a % 3 FROM t ORDER BY a % 4"), Kind.INVALID);
    }

    // Beside a plain key, and through a qualifier.
    @Test
    void testAnExpressionItemBesideAnAliasAndAQualifiedOne() {
        assertEquals(List.of(List.of(1L, 0L), List.of(2L, 0L), List.of(0L, 1L), List.of(1L, 1L), List.of(2L, 1L)),
                JoinTests.values(engine, "SELECT DISTINCT a % 3 AS k, a % 2 FROM t ORDER BY a % 2, k"));
        // A select item written `t.a % 3` is not the key `a % 3`, nor the other way round.
        failsWith(engine.execute("SELECT DISTINCT t.a % 3 AS k FROM t ORDER BY a % 3"), Kind.INVALID,
                "Unknown column: a");
    }
}
