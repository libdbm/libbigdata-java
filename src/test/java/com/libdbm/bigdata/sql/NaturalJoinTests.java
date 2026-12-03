package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * NATURAL joins: a
 * NATURAL join of each type joins as USING on the columns both sides share by name, so each expectation is the
 * answer for the USING join on those columns, with the shared columns first, in the left side's order, as USING
 * orders its output. With no shared name it is a cross join, as standard SQL says; an outer
 * one pairs every row, so an empty side still pads the other.
 */
class NaturalJoinTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static List<List<Object>> values(final Table table) {
        final var out = new ArrayList<List<Object>>();
        for (final var row : table.rows()) {
            out.add(new ArrayList<>(row.values()));
        }
        return out;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        register("t", List.of(row("id", 1L, "a", 10L, "s", "x"), row("id", 2L, "a", 20L, "s", "y"),
                row("id", 3L, "a", null, "s", "z")));
        register("u", List.of(row("id", 2L, "b", 200L, "s", "y"), row("id", 3L, "b", 300L, "s", "q"),
                row("id", 4L, "b", 400L, "s", "w"), row("id", null, "b", 500L, "s", "n")));
        register("v", List.of(row("id", 3L, "c", "c3"), row("id", 4L, "c", "c4")));
        register("w", List.of(row("x", 7L), row("x", 8L)));
        ok(engine.register("e", ok(Table.of("e", List.of(ok(IntegerColumn.of("x", DataType.INT64, List.of(), false))),
                new Schema(List.of(Field.of("x", DataType.INT64, false)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private void register(final String name, final List<Map<String, Object>> rows) {
        ok(engine.register(name, ok(Table.rows(name, rows))));
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    @Test
    void testANaturalJoinJoinsOnEveryColumnBothSidesShare() {
        final var result = query("SELECT * FROM t NATURAL JOIN u");
        assertEquals(List.of("id", "s", "a", "b"), result.schema().names());
        assertEquals(List.of(List.of(2L, "y", 20L, 200L)), values(result));
        assertEquals(values(query("SELECT * FROM t JOIN u USING (id, s)")), values(result));
        assertEquals(values(query("SELECT * FROM t NATURAL INNER JOIN u")), values(result));
    }

    @Test
    void testANaturalLEFTJoinPadsTheUnmatchedLeftRows() {
        // The padded rows of a batch follow its matched ones, as in USING (id, s).
        assertEquals(List.of(List.of(2L, "y", 20L, 200L), Arrays.asList(1L, "x", 10L, null),
                Arrays.asList(3L, "z", null, null)), values(query("SELECT * FROM t NATURAL LEFT JOIN u")));
        assertEquals(values(query("SELECT * FROM t NATURAL LEFT OUTER JOIN u")),
                values(query("SELECT * FROM t NATURAL LEFT JOIN u")));
    }

    @Test
    void testANaturalRIGHTJoinTakesTheRightKeysForTheRightOnlyRows() {
        assertEquals(List.of(List.of(2L, "y", 20L, 200L), Arrays.asList(3L, "q", null, 300L),
                Arrays.asList(4L, "w", null, 400L), Arrays.asList(null, "n", null, 500L)),
                values(query("SELECT * FROM t NATURAL RIGHT JOIN u")));
    }

    @Test
    void testANaturalFULLJoinCoalescesTheSharedColumns() {
        assertEquals(List.of(List.of(2L, "y", 20L, 200L), Arrays.asList(1L, "x", 10L, null),
                Arrays.asList(3L, "z", null, null), Arrays.asList(3L, "q", null, 300L),
                Arrays.asList(4L, "w", null, 400L), Arrays.asList(null, "n", null, 500L)),
                values(query("SELECT * FROM t NATURAL FULL OUTER JOIN u")));
    }

    @Test
    void testANaturalJoinReadsTheColumnsOfTheJoinsBeforeIt() {
        // t NATURAL JOIN v shares id; its output and u then share id and s.
        assertEquals(List.of(Arrays.asList(3L, null, "z", "c3")), values(query("SELECT * FROM t NATURAL JOIN v")));
        assertEquals(List.of(), values(query("SELECT * FROM t NATURAL JOIN v NATURAL JOIN u")));
        assertEquals(values(query("SELECT * FROM t JOIN v USING (id) JOIN u USING (id, s)")),
                values(query("SELECT * FROM t NATURAL JOIN v NATURAL JOIN u")));
    }

    @Test
    void testANaturalJoinTakesTheSharedColumnsInTheLeftOutputsOrder() {
        register("x", List.of(row("s", "y", "k", 1L)));
        // The left output is [s, id, a, k], so the columns it shares with u are s, then id.
        final var result = query("SELECT * FROM t JOIN x USING (s) NATURAL JOIN u");
        assertEquals(List.of("s", "id", "a", "k", "b"), result.schema().names());
        assertEquals(List.of(List.of("y", 2L, 20L, 1L, 200L)), values(result));
    }

    @Test
    void testWithNoSharedColumnANaturalJoinIsACrossJoin() {
        final var result = query("SELECT * FROM t NATURAL JOIN w");
        assertEquals(List.of("id", "a", "s", "x"), result.schema().names());
        assertEquals(values(query("SELECT * FROM t CROSS JOIN w")), values(result));
        assertEquals(6, result.size());
        assertEquals(0, query("SELECT * FROM t NATURAL JOIN e").size());
    }

    @Test
    void testWithNoSharedColumnAnOuterNaturalJoinPadsAgainstAnEmptySide() {
        // Standard SQL's outer join with no join column is ON TRUE: an empty side pads the other.
        assertEquals(List.of(Arrays.asList(1L, 10L, "x", null), Arrays.asList(2L, 20L, "y", null),
                Arrays.asList(3L, null, "z", null)), values(query("SELECT * FROM t NATURAL LEFT JOIN e")));
        assertEquals(List.of(Arrays.asList(null, 1L, 10L, "x"), Arrays.asList(null, 2L, 20L, "y"),
                Arrays.asList(null, 3L, null, "z")), values(query("SELECT * FROM e NATURAL RIGHT JOIN t")));
        assertEquals(3, query("SELECT * FROM t NATURAL FULL JOIN e").size());
        assertEquals(values(query("SELECT * FROM t CROSS JOIN w")),
                values(query("SELECT * FROM t NATURAL LEFT JOIN w")));
    }

    /**
     * A NATURAL join is a USING join on the columns both sides have, matched in any case; with none it pairs every
     * row.
     */
    @Nested
    class Matching {

        @BeforeEach
        void setup() {
            final var first = new ArrayList<Map<String, Object>>();
            for (var i = 0L; i < 4; i++) {
                first.add(row("id", i, "g", i % 2, "a", "a" + i));
            }
            final var second = new ArrayList<Map<String, Object>>();
            for (var i = 2L; i < 6; i++) {
                second.add(row("G", i % 2, "id", i, "b", "b" + i));
            }
            register("t", first);
            register("u", second);
            register("v", List.of(row("z", 1L), row("z", 2L)));
        }

        @ParameterizedTest(name = "NATURAL {0}JOIN is USING the common columns")
        @ValueSource(strings = {"", "INNER ", "LEFT ", "RIGHT ", "FULL "})
        void testNATURALJOINIsUSINGTheCommonColumns(final String kind) {
            assertEquals(query("SELECT * FROM t " + kind + "JOIN u USING (id, g) ORDER BY id, b").rows(),
                    query("SELECT * FROM t NATURAL " + kind + "JOIN u ORDER BY id, b").rows());
        }

        @Test
        void testTheKeyColumnsComeFirstAsForUSING() {
            assertEquals(List.of("id", "g", "a", "b"), query("SELECT * FROM t NATURAL JOIN u").schema().names());
        }

        @Test
        void testNoCommonColumnPairsEveryRow() {
            assertEquals(8L, query("SELECT COUNT(*) AS n FROM t NATURAL JOIN v").row(0).get("n"));
        }

        @Test
        void testNATURALWithONIsInvalid() {
            failsWith(engine.execute("SELECT * FROM t NATURAL JOIN u ON t.id = u.id"), Kind.INVALID);
        }
    }
}
