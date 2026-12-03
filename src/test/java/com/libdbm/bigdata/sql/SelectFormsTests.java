package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A SELECT alias without AS and in HAVING, GROUP BY ALL and ORDER BY ALL, as in DuckDB, positions staying rejected.
 */
class SelectFormsTests {

    private SQLEngine engine;

    /**
     * A table {@code t} of {@code id, dept, age}, each row given as those three values.
     */
    static Table table(final Object[]... rows) {
        final var maps = new ArrayList<Map<String, Object>>();
        for (final var row : rows) {
            final var map = new LinkedHashMap<String, Object>();
            map.put("id", row[0]);
            map.put("dept", row[1]);
            map.put("age", row[2]);
            maps.add(map);
        }
        return ok(Table.rows("t", maps, new Schema(List.of(Field.of("id", DataType.INT64),
                Field.of("dept", DataType.STRING), Field.of("age", DataType.INT64)))));
    }

    /**
     * Each row's values, a decimal as its text.
     */
    static List<List<Object>> rows(final SQLEngine engine, final String sql) {
        return JoinTests.values(engine, sql).stream().map(row -> row.stream()
                .map(value -> value instanceof Decimal ? value.toString() : value).toList()).toList();
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", table(new Object[]{1L, "Eng", 30L}, new Object[]{2L, "Eng", 9L},
                new Object[]{3L, "HR", 29L})));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testAnAliasWithoutAS() {
        final var result = ok(engine.execute("SELECT id x, dept y FROM t WHERE id = 1"));
        assertEquals(List.of("x", "y"), result.schema().names());
        assertEquals(List.of(List.of(3L)), rows(engine, "SELECT id x FROM t ORDER BY x DESC LIMIT 1"));
    }

    @Test
    void testAnAliasInHAVINGWinningOverAnUngroupedColumn() {
        assertEquals(List.of(List.of("Eng", "39")),
                rows(engine, "SELECT dept, SUM(age) AS s FROM t GROUP BY dept HAVING s > 30 ORDER BY dept"));
        assertEquals(List.of(List.of("Eng", 2L)),
                rows(engine, "SELECT dept, COUNT(*) AS id FROM t GROUP BY dept HAVING id > 1"));
        // A grouped column keeps its name.
        assertEquals(List.of(List.of("HR", 1L)),
                rows(engine, "SELECT dept, COUNT(*) AS dept_n FROM t GROUP BY dept HAVING dept = 'HR'"));
    }

    @Test
    void testGROUPBYALLAndORDERBYALL() {
        assertEquals(List.of(List.of("Eng", false, 1L), List.of("Eng", true, 1L), List.of("HR", true, 1L)),
                rows(engine, "SELECT dept, age > 20 AS old, COUNT(*) AS n FROM t GROUP BY ALL ORDER BY ALL"));
        assertEquals(List.of(List.of("Eng", "ENG", 2L), List.of("HR", "HR", 1L)),
                rows(engine, "SELECT dept, UPPER(dept) u, COUNT(*) c FROM t GROUP BY ALL ORDER BY ALL"));
        assertEquals(List.of(List.of(3L)), rows(engine, "SELECT COUNT(*) FROM t GROUP BY ALL"));
        assertEquals(List.of(List.of("HR", 3L), List.of("Eng", 2L), List.of("Eng", 1L)),
                rows(engine, "SELECT dept, id FROM t ORDER BY ALL DESC"));
        assertEquals(List.of(List.of(1L, "Eng", 30L), List.of(2L, "Eng", 9L), List.of(3L, "HR", 29L)),
                rows(engine, "SELECT * FROM t ORDER BY ALL"));
    }

    @Test
    void testAPositionStaysRejected() {
        failsWith(engine.execute("SELECT dept FROM t GROUP BY 1"), Kind.INVALID);
        failsWith(engine.execute("SELECT dept FROM t ORDER BY 1"), Kind.INVALID);
    }

    // An alias in HAVING matches as the column name does.
    @Test
    void testAnAliasInHAVINGMatchesAsANameDoes() {
        // An unquoted alias in any case; a quoted name exactly, so "S" is no alias of s.
        assertEquals(List.of(List.of("Eng", "39")),
                rows(engine, "SELECT dept, SUM(age) AS S FROM t GROUP BY dept HAVING s > 30 ORDER BY dept"));
        failsWith(engine.execute("SELECT dept, SUM(age) AS s FROM t GROUP BY dept HAVING \"S\" > 30"),
                Kind.INVALID, "Column \"S\" must appear in the GROUP BY clause");
        // Inside an aggregate the name reads the input rows, where there is no s.
        failsWith(engine.execute("SELECT dept, SUM(age) AS s FROM t GROUP BY dept HAVING SUM(s) > 30"),
                Kind.INVALID, "Unknown column: s");
        // An alias of a grouped column, and of the aggregate of a global aggregate.
        assertEquals(List.of(List.of("Eng", 30L), List.of("HR", 29L)),
                rows(engine, "SELECT dept, age AS a FROM t GROUP BY dept, age HAVING a > 20 ORDER BY dept"));
        assertEquals(List.of(List.of(3L)), rows(engine, "SELECT COUNT(*) AS c FROM t HAVING c > 1"));
    }
}
