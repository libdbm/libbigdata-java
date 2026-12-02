package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.libdbm.bigdata.core.Kind;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * {@code SELECT *} over grouping sets answers as the UNION ALL of one plain GROUP BY per set, as DuckDB 1.5.5, the
 * star's qualified columns found alike the unqualified keys; a star column that is no key is INVALID as the plain
 * GROUP BY gives it.
 */
class GroupingStarTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", GroupingSetsTests.table()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    @ParameterizedTest(name = "{0} answers as a union of plain groupings")
    @CsvSource(delimiter = ';', value = {
            "SELECT * FROM t GROUP BY GROUPING SETS ((id, dept, tag)); SELECT * FROM t GROUP BY id, dept, tag",
            "SELECT * FROM t GROUP BY ROLLUP (id, dept, tag); SELECT * FROM t GROUP BY id, dept, tag UNION ALL "
                    + "SELECT id, dept, NULL FROM t GROUP BY id, dept UNION ALL SELECT id, NULL, NULL FROM t GROUP BY id "
                    + "UNION ALL SELECT NULL, NULL, NULL",
            "SELECT t.* FROM t GROUP BY ROLLUP (id, dept, tag); SELECT * FROM t GROUP BY id, dept, tag UNION ALL "
                    + "SELECT id, dept, NULL FROM t GROUP BY id, dept UNION ALL SELECT id, NULL, NULL FROM t GROUP BY id "
                    + "UNION ALL SELECT NULL, NULL, NULL",
            "SELECT * FROM t AS u GROUP BY CUBE (tag, dept, id); SELECT * FROM t GROUP BY id, dept, tag UNION ALL "
                    + "SELECT NULL, dept, tag FROM t GROUP BY dept, tag UNION ALL SELECT id, NULL, tag FROM t GROUP BY "
                    + "id, tag UNION ALL SELECT NULL, NULL, tag FROM t GROUP BY tag UNION ALL SELECT id, dept, NULL FROM t "
                    + "GROUP BY id, dept UNION ALL SELECT NULL, dept, NULL FROM t GROUP BY dept UNION ALL SELECT id, NULL, "
                    + "NULL FROM t GROUP BY id UNION ALL SELECT NULL, NULL, NULL",
            "SELECT *, COUNT(*) AS n, GROUPING(t.id) AS g FROM t GROUP BY ROLLUP (t.id, DEPT, tag); SELECT *, COUNT(*), 0 "
                    + "FROM t GROUP BY id, dept, tag UNION ALL SELECT id, dept, NULL, COUNT(*), 0 FROM t GROUP BY id, dept "
                    + "UNION ALL SELECT id, NULL, NULL, COUNT(*), 0 FROM t GROUP BY id UNION ALL "
                    + "SELECT NULL, NULL, NULL, COUNT(*), 1 FROM t"})
    void testAStarOverGroupingSetsAnswersAsAUnionOfPlainGroupings(final String sql, final String union) {
        assertEquals(GroupingPassTests.answer(engine, union), GroupingPassTests.answer(engine, sql));
    }

    /**
     * DuckDB 1.5.5's rows and names; the star's columns keep the table's names.
     */
    @Test
    void testAStarOverAROLLUPIsDuckDBs() {
        final var result = ok(engine.execute("SELECT * FROM t GROUP BY ROLLUP (id, dept, tag)"));
        assertEquals(List.of("id", "dept", "tag"), result.schema().names());
        assertEquals(13, result.rows().size());
        assertEquals(List.of("id", "dept", "tag"), ok(engine.execute("SELECT * FROM t GROUP BY ROLLUP (ID, Dept, "
                + "tag)")).schema().names());
    }

    /**
     * A star column that is no key is INVALID with the plain GROUP BY's message.
     */
    @Test
    void testAStarColumnThatIsNoKeyIsInvalidAsThePlainGROUPBY() {
        failsWith(engine.execute("SELECT * FROM t GROUP BY id, dept"), Kind.INVALID,
                "Column \"tag\" must appear in the GROUP BY clause or be used in an aggregate function");
        failsWith(engine.execute("SELECT * FROM t GROUP BY ROLLUP (id, dept)"), Kind.INVALID,
                "Column \"tag\" must appear in the GROUP BY clause or be used in an aggregate function");
        failsWith(engine.execute("SELECT t.* FROM t GROUP BY GROUPING SETS ((id), (dept))"), Kind.INVALID,
                "Column \"tag\" must appear in the GROUP BY clause or be used in an aggregate function");
    }
}
