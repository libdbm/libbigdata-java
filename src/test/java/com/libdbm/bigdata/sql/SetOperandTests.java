package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Parenthesized set-operation operands: an operand with its own operations, ORDER BY and LIMIT, which apply to it
 * before the operation around it, and a parenthesized first operand, which the parser hands on as
 * {@code SELECT * FROM (query)} with the alias {@code ""}. Every expected value
 * is DuckDB's for the same statement, over a = {1, 1, 2, 3}, b = {2, 3, 3, 4} and c = {3, 5, 5}.
 */
class SetOperandTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        for (final var entry : Map.of("a", List.of(1L, 1L, 2L, 3L), "b", List.of(2L, 3L, 3L, 4L), "c",
                List.of(3L, 5L, 5L)).entrySet()) {
            final var rows = entry.getValue().stream().map(value -> Map.<String, Object>of("v", value)).toList();
            ok(engine.register(entry.getKey(), ok(Table.rows(entry.getKey(), rows))));
        }
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Object> column(final String sql) {
        return ok(engine.execute(sql)).column(0).values();
    }

    private List<Object> sorted(final String sql) {
        final var out = new ArrayList<>(column(sql));
        out.sort((x, y) -> Long.compare((Long) x, (Long) y));
        return out;
    }

    @Test
    void testParenthesesGroupTheOperationsAsWritten() {
        assertEquals(List.of(3L), sorted("(SELECT v FROM a UNION SELECT v FROM b) INTERSECT SELECT v FROM c"));
        assertEquals(List.of(1L, 2L, 3L), sorted("SELECT v FROM a UNION (SELECT v FROM b INTERSECT SELECT v FROM c)"));
        // Without them INTERSECT binds tighter.
        assertEquals(List.of(1L, 2L, 3L), sorted("SELECT v FROM a UNION SELECT v FROM b INTERSECT SELECT v FROM c"));
    }

    @Test
    void testParenthesesGroupAnEXCEPTChain() {
        assertEquals(List.of(1L, 3L), sorted("SELECT v FROM a EXCEPT (SELECT v FROM b EXCEPT SELECT v FROM c)"));
        assertEquals(List.of(1L), sorted("SELECT v FROM a EXCEPT SELECT v FROM b EXCEPT SELECT v FROM c"));
    }

    @Test
    void testARightOperandKeepsItsOwnORDERBYAndLIMIT() {
        assertEquals(List.of(2L, 3L, 5L), sorted("SELECT v FROM c UNION (SELECT v FROM b ORDER BY v LIMIT 1)"));
        assertEquals(List.of(3L), sorted("SELECT v FROM c INTERSECT (SELECT v FROM b ORDER BY v DESC LIMIT 2)"));
    }

    @Test
    void testAFirstOperandKeepsItsOwnORDERBYAndLIMIT() {
        assertEquals(List.of(1L, 3L, 5L), sorted("(SELECT v FROM a ORDER BY v LIMIT 1) UNION SELECT v FROM c"));
    }

    @Test
    void testTheOuterORDERBYAndLIMITApplyToTheWholeResult() {
        assertEquals(List.of(2L, 2L, 3L),
                column("(SELECT v FROM a ORDER BY v DESC LIMIT 2) UNION ALL (SELECT v FROM b ORDER BY v LIMIT 1) "
                        + "ORDER BY v"));
        assertEquals(List.of(1L, 3L, 5L, 5L),
                column("(SELECT v FROM a EXCEPT SELECT v FROM b) UNION ALL SELECT v FROM c ORDER BY v"));
        assertEquals(List.of(1L, 1L, 2L),
                column("(SELECT v FROM a UNION ALL SELECT v FROM b) UNION ALL SELECT v FROM c ORDER BY v LIMIT 3"));
    }

    @Test
    void testAWholeStatementInParenthesesIsTheStatement() {
        assertEquals(List.of(3L, 2L), column("(SELECT v FROM a ORDER BY v DESC LIMIT 2)"));
        assertEquals(List.of(1L, 2L, 3L, 5L), sorted("(SELECT v FROM a) UNION SELECT v FROM c"));
    }

    @Test
    void testAParenthesizedFirstOperandNamesTheColumns() {
        final var result = ok(engine.execute("(SELECT v AS w FROM a UNION SELECT v FROM b) INTERSECT SELECT v FROM c"));
        assertEquals(List.of("w"), result.schema().names());
        assertEquals(List.of(3L), result.column("w").value().orElseThrow().values());
    }
}
