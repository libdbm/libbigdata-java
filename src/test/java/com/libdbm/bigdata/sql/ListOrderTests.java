package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.stream.Collectors;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * LIST values compare and order as DuckDB orders them: element by element, a
 * NULL element equal to another and after every value, a prefix first, a NULL list NULL; for {@code =}, {@code <},
 * IS NOT DISTINCT FROM, MIN and MAX, ORDER BY, join keys and INTERSECT ALL. Arithmetic on a list is refused when the
 * query is planned.
 */
class ListOrderTests {

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
            Field.nested("x", DataType.LIST, List.of(Field.of("element", DataType.INT64)))));

    private SQLEngine engine;

    private static Table lists(final String name, final List<List<Long>> values) {
        final var rows = new ArrayList<HashMap<String, Object>>();
        for (var i = 0; i < values.size(); i++) {
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("x", values.get(i));
            rows.add(row);
        }
        return ok(Table.rows(name, rows, SCHEMA));
    }

    private static HashMap<String, Object> name(final String name) {
        final var row = new HashMap<String, Object>();
        row.put("name", name);
        return row;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", lists("t", Arrays.asList(List.of(1L, 2L), List.of(1L), Arrays.asList(1L, null), null,
                List.of(2L), List.of()))));
        ok(engine.register("u", lists("u", Arrays.asList(List.of(1L, 2L), Arrays.asList(1L, null), null,
                List.of(1L, 2L)))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * Each row's values joined by {@code |}.
     */
    private List<String> rows(final String sql) {
        return JoinTests.values(engine, sql).stream().map(row -> row.stream().map(String::valueOf)
                .collect(Collectors.joining("|"))).toList();
    }

    @Test
    void testComparisonsNULLElementsAfterEveryValue() {
        // [1, NULL] against [1, 2], then against itself.
        assertEquals(List.of("false|false|false", "true|false|true"), rows("SELECT a.x = b.x AS eq, a.x < b.x AS lt, "
                + "a.x IS NOT DISTINCT FROM b.x AS same FROM t a, t b WHERE a.id = 2 AND b.id IN (0, 2) "
                + "ORDER BY b.id"));
        // [1] < [1, 2]; against NULL, NULL; [1] < [] is false.
        assertEquals(List.of("true", "null", "false"), rows("SELECT a.x < b.x FROM t a, t b WHERE a.id = 1 "
                + "AND b.id IN (0, 3, 5) ORDER BY b.id"));
    }

    @Test
    void testASplitComparedWithASplit() {
        ok(engine.register("people", ok(Table.rows("people", List.of(name("Bob"), name("Ali"), name("Lola"))))));
        assertEquals(List.of("Bob"), rows("SELECT name FROM people WHERE string_split(name, 'l') = "
                + "string_split('Bob', 'l')"));
        assertEquals(List.of("Ali|Ali", "Bob|Bob", "Lola|Lola"), rows("SELECT p.name AS a, q.name AS b FROM people p "
                + "JOIN people q ON string_split(p.name, 'l') = string_split(q.name, 'l') ORDER BY a"));
    }

    @Test
    void testMINAndMAX() {
        assertEquals(List.of("[]|[2]"), rows("SELECT MIN(x), MAX(x) FROM t"));
    }

    @Test
    void testORDERBYAscendingAndDescending() {
        assertEquals(List.of("[]", "[1]", "[1, 2]", "[1, null]", "[2]", "null"), rows("SELECT x FROM t ORDER BY x"));
        assertEquals(List.of("[2]", "[1, null]", "[1, 2]", "[1]", "[]", "null"),
                rows("SELECT x FROM t ORDER BY x DESC"));
    }

    // A join on a list.
    @Test
    void testAJoinOnAList() {
        assertEquals(List.of("0|0", "0|3", "2|1"), rows("SELECT a.id AS l, b.id AS r FROM t a JOIN u b ON a.x = b.x "
                + "ORDER BY l, r"));
    }

    @Test
    void testINTERSECTALLOverAListColumn() {
        assertEquals(List.of("[1, 2]", "[1, null]", "null"),
                rows("SELECT x FROM u INTERSECT ALL SELECT x FROM t ORDER BY x"));
    }

    // Arithmetic on a list is refused when the query is bound.
    @Test
    void testArithmeticOnAListIsABinderError() {
        for (final var sql : List.of("SELECT x + 1 FROM t", "SELECT -x FROM t")) {
            failsWith(engine.execute(sql), Kind.INVALID, "Cannot apply");
        }
    }

    // The messages, a sort past the top-N, and the other places a list is ordered.

    @Test
    void testTheArithmeticMessages() {
        final String[][] cases = {{"x + 1", "Cannot apply + to list and int32"},
                {"-x", "Cannot apply - to int64 and list"}, {"1 - x", "Cannot apply - to int32 and list"},
                {"x * x", "Cannot apply * to list and list"}, {"x % 2", "Cannot apply % to list and int32"}};
        for (final var each : cases) {
            assertEquals(each[1], failsWith(engine.execute("SELECT " + each[0] + " FROM t"), Kind.INVALID).message(),
                    each[0]);
        }
    }

    @Test
    void testAListOrdersWithNULLSFIRSTAndUnderALimit() {
        assertEquals(List.of("null", "[]", "[1]", "[1, 2]", "[1, null]", "[2]"),
                rows("SELECT x FROM t ORDER BY x NULLS FIRST"));
        assertEquals(List.of("[]", "[1]"), rows("SELECT x FROM t ORDER BY x LIMIT 2"));
    }

    @Test
    void testAListGroupsAndIsDistinct() {
        assertEquals(List.of("[1, 2]|2", "[1, null]|1", "null|1"),
                rows("SELECT x, COUNT(*) AS c FROM u GROUP BY x ORDER BY x"));
        assertEquals(List.of("[1, 2]", "[1, null]", "null"), rows("SELECT DISTINCT x FROM u ORDER BY x"));
        assertEquals(List.of("[1, 2]", "[1, null]", "null"),
                rows("SELECT x FROM u INTERSECT SELECT x FROM t ORDER BY x"));
    }
}
