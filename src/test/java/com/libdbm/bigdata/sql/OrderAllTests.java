package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * ORDER BY ALL sorts by every output column, GROUP BY ALL groups by every item that reads a column, HAVING can name
 * an alias that is the GROUP BY key, and QUALIFY needs a window function, each as in DuckDB 1.5.5.
 */
class OrderAllTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", SelectFormsTests.table(new Object[]{1L, "Eng", 30L}, new Object[]{2L, "Eng", 9L},
                new Object[]{3L, "Sales", 100L}, new Object[]{4L, null, null}, new Object[]{10L, "HR", 41L})));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @Test
    void testORDERBYALLOverASetOperationSortsItsOutput() {
        assertEquals(List.of(List.of("a"), List.of("b")), SelectFormsTests.rows(engine,
                "SELECT 'b' UNION SELECT 'a' ORDER BY ALL"));
        assertEquals(List.of(List.of(0L), List.of(2L), List.of(3L), List.of(4L), List.of(5L), List.of(11L)),
                SelectFormsTests.rows(engine, "SELECT id + 1 FROM t UNION SELECT 0 ORDER BY ALL"));
    }

    @Test
    void testORDERBYALLWithALiteralItem() {
        assertEquals(List.of(List.of(1L, 1L), List.of(2L, 1L), List.of(3L, 1L), List.of(4L, 1L), List.of(10L, 1L)),
                SelectFormsTests.rows(engine, "SELECT id, 1 FROM t ORDER BY ALL"));
    }

    @Test
    void testGROUPBYALLSkipsConstantItems() {
        assertEquals(List.of(List.of(2L, 5L)), SelectFormsTests.rows(engine, "SELECT 2, count(*) FROM t GROUP BY ALL"));
        assertEquals(List.of(Arrays.asList(1L, "Eng", 2L), Arrays.asList(1L, "HR", 1L), Arrays.asList(1L, "Sales", 1L),
                Arrays.asList(1L, null, 1L)),
                SelectFormsTests.rows(engine, "SELECT 1 AS one, dept, count(*) FROM t "
                        + "GROUP BY ALL ORDER BY dept NULLS LAST"));
    }

    /**
     * ORDER BY ALL by the projection's names, a repeated one
     * numbered, with its direction and NULLS; GROUP BY ALL over a star, skipping a subquery reading no column; ALL
     * beside another sort key, or another GROUP BY item, refused.
     */
    @Test
    void testALLReadsTheProjectionsNamesAndStandsAlone() {
        assertEquals(List.of(Arrays.asList(null, null), List.of("Sales", "Sales"), List.of("HR", "HR"),
                List.of("Eng", "Eng"), List.of("Eng", "Eng")),
                SelectFormsTests.rows(engine, "SELECT dept, dept FROM t "
                        + "ORDER BY ALL DESC NULLS FIRST"));
        assertEquals(List.of(List.of("Eng", "Eng"), List.of("Eng", "Eng"), List.of("Eng", "HR"),
                List.of("Eng", "Sales"), Arrays.asList("Eng", null)),
                SelectFormsTests.rows(engine,
                        "SELECT a.dept, b.dept FROM t a, t b WHERE a.id = 1 ORDER BY ALL"));
        final var result = ok(engine.execute("SELECT dept, upper(dept), upper(dept) FROM t ORDER BY ALL"));
        assertEquals(List.of("dept", "upper", "upper_3"), result.schema().names());
        assertEquals(List.of(List.of("Eng", 1L), List.of("Eng", 2L), List.of("HR", 10L), List.of("Sales", 3L),
                Arrays.asList(null, 4L)),
                SelectFormsTests.rows(engine, "SELECT a.dept, b.id FROM t a JOIN t b "
                        + "ON a.id = b.id ORDER BY ALL"));
        assertEquals(List.of(List.of(1L, "Eng", 30L, 1L), List.of(2L, "Eng", 9L, 1L), List.of(3L, "Sales", 100L, 1L),
                Arrays.asList(4L, null, null, 1L), List.of(10L, "HR", 41L, 1L)),
                SelectFormsTests.rows(engine,
                        "SELECT *, count(*) c FROM t GROUP BY ALL ORDER BY ALL"));
        assertEquals(List.of(List.of("Eng", 1L), List.of("HR", 1L), List.of("Sales", 1L), Arrays.asList(null, 1L)),
                SelectFormsTests.rows(engine, "SELECT dept, (SELECT 1) s FROM t GROUP BY ALL ORDER BY ALL"));
        failsWith(engine.execute("SELECT dept, id FROM t ORDER BY ALL, id"), Kind.UNSUPPORTED,
                "Unsupported SQL expression: AllExpression");
        failsWith(engine.execute("SELECT dept, id FROM t ORDER BY id, ALL"), Kind.UNSUPPORTED,
                "Unsupported SQL expression: AllExpression");
        failsWith(engine.execute("SELECT dept FROM t GROUP BY ALL, dept"), Kind.INVALID,
                "SQL Parse Error at line 1, column 32: end of input expected");
    }

    @Test
    void testHAVINGNamesAnAliasThatIsTheGROUPBYKey() {
        assertEquals(List.of(List.of("Eng"), List.of("HR"), List.of("Sales")), SelectFormsTests.rows(engine,
                "SELECT dept AS d FROM t GROUP BY d HAVING d IS NOT NULL ORDER BY d"));
        assertEquals(List.of(List.of("ENG")),
                SelectFormsTests.rows(engine, "SELECT upper(dept) AS d FROM t GROUP BY d HAVING d = 'ENG'"));
    }

    @Test
    void testQUALIFYWithoutAWindowFunctionIsAnError() {
        failsWith(engine.execute("SELECT id FROM t QUALIFY id > 2"), Kind.INVALID, "window function");
        // A window function in the SELECT list is enough.
        assertEquals(List.of(List.of(4L, 4L), List.of(10L, 5L)), SelectFormsTests.rows(engine,
                "SELECT id, row_number() OVER (ORDER BY id) r FROM t QUALIFY id > 3 ORDER BY id"));
    }
}
