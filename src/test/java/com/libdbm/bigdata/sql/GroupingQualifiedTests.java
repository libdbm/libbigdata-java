package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A grouping-set key and a SELECT, HAVING, ORDER BY or GROUPING() reference to it match whether either is written
 * qualified, as the plain GROUP BY matches them and as DuckDB 1.5.5 answers; a name two tables of a join share is
 * still INVALID.
 */
class GroupingQualifiedTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final long id, final String dept) {
        final var map = new LinkedHashMap<String, Object>();
        map.put("id", (int) id);
        map.put("dept", dept);
        return map;
    }

    private static List<Object> values(final Object... values) {
        return Arrays.asList(values);
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        final var rows = List.of(row(1L, "a"), row(2L, "b"));
        ok(engine.register("t", ok(Table.rows("t", rows, new Schema(List.of(Field.of("id", DataType.INT32),
                Field.of("dept", DataType.STRING)))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<List<Object>> rows(final String sql) {
        return SelectFormsTests.rows(engine, sql);
    }

    /**
     * GROUPING gives 0 on the grouped rows and 1 on the total, as DuckDB 1.5.5 gives it.
     */
    @Test
    void testGROUPINGOfAKeyWrittenQualifiedOneWayIsDuckDBs() {
        final var expected = List.of(values(1L, 1L, 0L), values(2L, 1L, 0L), values(null, 2L, 1L));
        assertEquals(expected, rows("SELECT t.id, COUNT(*) AS n, GROUPING(id) AS g FROM t GROUP BY ROLLUP (t.id) "
                + "ORDER BY ALL"));
        assertEquals(expected, rows("SELECT id, COUNT(*) AS n, GROUPING(t.id) AS g FROM t GROUP BY ROLLUP (id) "
                + "ORDER BY ALL"));
    }

    /**
     * A key written unqualified answers written qualified in SELECT: 1, 2, NULL, as DuckDB 1.5.5 gives it.
     */
    @Test
    void testAKeyWrittenUnqualifiedAnswersWrittenQualifiedInSELECT() {
        assertEquals(List.of(values(1L), values(2L), values((Object) null)),
                rows("SELECT t.id FROM t GROUP BY ROLLUP (id) ORDER BY ALL"));
        assertEquals(List.of(values(2L), values(1L), values((Object) null)),
                rows("SELECT t.id FROM t GROUP BY ROLLUP (id) ORDER BY t.id DESC"));
    }

    @ParameterizedTest(name = "{0} answers as a union of plain groupings")
    @CsvSource(delimiter = ';', value = {
            "SELECT id, COUNT(*) AS n FROM t GROUP BY ROLLUP (t.id) HAVING t.id > 1; SELECT id, COUNT(*) FROM t "
                    + "GROUP BY id HAVING id > 1",
            "SELECT T.Dept, COUNT(*) FROM t GROUP BY CUBE (id, dept) HAVING GROUPING(t.id, DEPT) = 1; SELECT NULL, "
                    + "COUNT(*) FROM t GROUP BY id",
            "SELECT t.id + 1, SUM(t.id) FROM t GROUP BY GROUPING SETS ((id + 1), ()); SELECT id + 1, SUM(id) FROM t "
                    + "GROUP BY id + 1 UNION ALL SELECT NULL, SUM(id) FROM t",
            "SELECT u.id, u.dept FROM t AS u GROUP BY ROLLUP (id, u.dept); SELECT id, dept FROM t GROUP BY id, dept "
                    + "UNION ALL SELECT id, NULL FROM t GROUP BY id UNION ALL SELECT NULL, NULL"})
    void testAKeyWrittenQualifiedOneWayAnswersAsAUnionOfPlainGroupings(final String sql, final String union) {
        assertEquals(GroupingPassTests.answer(engine, union), GroupingPassTests.answer(engine, sql));
    }

    /**
     * A name both sides of a join have stays INVALID, as DuckDB 1.5.5 refuses it.
     */
    @Test
    void testANameTwoTablesShareIsStillInvalid() {
        final var sql = "SELECT id FROM t AS a JOIN t AS b ON a.id = b.id GROUP BY ";
        failsWith(engine.execute(sql + "ROLLUP (a.id)"), Kind.INVALID);
        failsWith(engine.execute(sql + "ROLLUP (a.id, b.id)"), Kind.INVALID);
        failsWith(engine.execute("SELECT a.id FROM t AS a JOIN t AS b ON a.id = b.id GROUP BY ROLLUP (id)"),
                Kind.INVALID, "Ambiguous column \"id\"");
    }
}
