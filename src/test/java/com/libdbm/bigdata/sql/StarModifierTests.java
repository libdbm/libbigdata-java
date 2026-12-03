package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code * EXCLUDE}, {@code * REPLACE} and {@code COLUMNS('regex')}, each answer as DuckDB gives it; then the
 * modifiers with the other clauses, and over grouping sets, where the star answers as DuckDB 1.5.5.
 */
class StarModifierTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final long id, final String name, final long age) {
        final var map = new LinkedHashMap<String, Object>();
        map.put("id", id);
        map.put("name", name);
        map.put("age", age);
        return map;
    }

    private static List<Object> answer(final List<String> names, final List<?>... rows) {
        return List.of(names, List.of(rows));
    }

    private static List<Object> values(final Object... values) {
        return Arrays.asList(values);
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("t", ok(Table.rows("t", List.of(row(1L, "a", 30L), row(2L, "b", 40L))))));
        ok(engine.register("g", GroupingSetsTests.table()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The names and rows of {@code sql}'s answer.
     */
    private List<Object> run(final String sql) {
        final var result = ok(engine.execute(sql));
        final var rows = new ArrayList<List<Object>>();
        result.rows().forEach(row -> rows.add(new ArrayList<>(row.values())));
        return List.of(result.schema().names(), rows);
    }

    @Test
    void testEXCLUDEWithOrWithoutParenthesesAndQualified() {
        assertEquals(answer(List.of("id", "age"), values(1L, 30L)), run("SELECT * EXCLUDE (name) FROM t WHERE id = 1"));
        assertEquals(answer(List.of("id", "age"), values(1L, 30L)), run("SELECT * EXCLUDE name FROM t WHERE id = 1"));
        assertEquals(answer(List.of("name"), values("a")), run("SELECT t.* EXCLUDE (id, AGE) FROM t WHERE id = 1"));
    }

    @Test
    void testREPLACEAndEXCLUDEWithREPLACE() {
        assertEquals(answer(List.of("id", "name", "age"), values(2L, "a", 30L)),
                run("SELECT * REPLACE (id * 2 AS id) FROM t WHERE id = 1"));
        assertEquals(answer(List.of("name", "age"), values("a", 31L)),
                run("SELECT * EXCLUDE (id) REPLACE (age + 1 AS age) FROM t WHERE id = 1"));
    }

    @Test
    void testCOLUMNSRegexSelectsTheColumnsAPartialMatchFinds() {
        assertEquals(answer(List.of("age"), values(30L)), run("SELECT COLUMNS('^a') FROM t WHERE id = 1"));
        assertEquals(answer(List.of("id", "name", "age"), values(2L, "b", 40L)),
                run("SELECT id, COLUMNS('a') FROM t WHERE id = 2"));
    }

    @Test
    void testANameTheStarLacksOrAPatternWithNoMatchIsInvalid() {
        failsWith(engine.execute("SELECT * EXCLUDE (nope) FROM t"), Kind.INVALID, "EXCLUDE");
        failsWith(engine.execute("SELECT * REPLACE (1 AS nope) FROM t"), Kind.INVALID, "REPLACE");
        failsWith(engine.execute("SELECT COLUMNS('A') FROM t"), Kind.INVALID, "No matching columns");
        failsWith(engine.execute("SELECT COLUMNS('" + "a".repeat(5000) + "') FROM t"), Kind.INVALID, "limited");
    }

    /**
     * The refusal messages, word for word, and a bad pattern refused by the regex engine.
     */
    @Test
    void testTheRefusals() {
        failsWith(engine.execute("SELECT * EXCLUDE (nope) FROM t"), Kind.INVALID,
                "Column \"nope\" in EXCLUDE list not found in FROM clause");
        failsWith(engine.execute("SELECT * REPLACE (1 AS nope) FROM t"), Kind.INVALID,
                "Column \"nope\" in REPLACE list not found in FROM clause");
        failsWith(engine.execute("SELECT COLUMNS('A') FROM t"), Kind.INVALID,
                "No matching columns found that match regex \"A\"");
        failsWith(engine.execute("SELECT COLUMNS('" + "a".repeat(5000) + "') FROM t"), Kind.INVALID,
                "A regular expression is limited to 4096 characters");
        failsWith(engine.execute("SELECT COLUMNS('(') FROM t"), Kind.INVALID, "missing ): (");
        failsWith(engine.execute("SELECT u.* EXCLUDE (id) FROM t"), Kind.INVALID, "Unknown table: u");
    }

    /**
     * Names found in any case, the column keeping its own; a repeated EXCLUDE; COLUMNS(*) and an empty pattern.
     */
    @Test
    void testNamesAndPatterns() {
        assertEquals(answer(List.of("name", "age"), values("A", 30L)),
                run("SELECT * EXCLUDE (ID) REPLACE (upper(Name) AS NAME) FROM t WHERE id = 1"));
        assertEquals(answer(List.of("name", "age"), values("a", 30L)),
                run("SELECT * EXCLUDE (id, id) FROM t WHERE id = 1"));
        assertEquals(answer(List.of("id", "name", "age"), values(1L, "a", 30L)),
                run("SELECT COLUMNS(*) FROM t WHERE id = 1"));
        assertEquals(answer(List.of("id", "name", "age"), values(1L, "a", 30L)),
                run("SELECT COLUMNS('') FROM t WHERE id = 1"));
        assertEquals(answer(List.of("id", "name", "age"), values("a", 1L, 30L)),
                run("SELECT * REPLACE (name AS id, id AS name) FROM t WHERE id = 1"));
        assertEquals(answer(List.of("column1"), values(1L)), run("SELECT COLUMNS('o')"));
        assertEquals(answer(List.of("one"), values(1L), values(1L)),
                run("SELECT * EXCLUDE (id, name, age), 1 AS one FROM t"));
    }

    /**
     * A REPLACE expression is an item like any other: a window function, an aggregate, a subquery's item.
     */
    @Test
    void testAREPLACEExpressionIsAnItem() {
        assertEquals(answer(List.of("id", "name", "age"), values(1L, "a", 2L), values(2L, "b", 1L)),
                run("SELECT * REPLACE (ROW_NUMBER() OVER (ORDER BY id DESC) AS age) FROM t ORDER BY id"));
        assertEquals(answer(List.of("id"), values(2L)), run("SELECT * EXCLUDE (name, age) REPLACE (COUNT(*) AS id) "
                + "FROM t"));
        assertEquals(answer(List.of("expr"), values(1L)), run("SELECT (SELECT * EXCLUDE (name, age) FROM t WHERE id "
                + "= 1)"));
    }

    /**
     * With WHERE, GROUP BY, GROUP BY ALL, DISTINCT ON and a join.
     */
    @Test
    void testWithTheOtherClauses() {
        assertEquals(answer(List.of("name", "age"), values("b", 40L)),
                run("SELECT * EXCLUDE (id) FROM t WHERE id = (SELECT MAX(id) FROM t)"));
        assertEquals(answer(List.of("id", "dept"), values(1L, "Eng"), values(2L, "Eng"), values(3L, "HR"),
                values(4L, null)), run("SELECT * EXCLUDE (tag) FROM g GROUP BY id, dept ORDER BY id"));
        assertEquals(answer(List.of("id", "dept", "COUNT"), values(1L, "Eng", 1L), values(2L, "Eng", 1L),
                values(3L, "HR", 1L), values(4L, null, 1L)),
                run("SELECT COLUMNS('d'), COUNT(*) FROM g GROUP BY ALL ORDER BY ALL"));
        assertEquals(answer(List.of("id", "dept"), values(1L, "Eng"), values(3L, "HR"), values(4L, null)),
                run("SELECT DISTINCT ON (dept) * EXCLUDE (tag) FROM g ORDER BY dept, id"));
        assertEquals(answer(List.of("name", "age", "id", "age_1"), values("a", 30L, 10L, 30L)),
                run("SELECT a.* EXCLUDE (id), b.* EXCLUDE (name) REPLACE (b.id * 10 AS id) FROM t AS a JOIN t AS b "
                        + "ON a.id = b.id WHERE a.id = 1"));
    }

    /**
     * Over grouping sets the modifiers list the FROM's columns, each the key it is, as DuckDB 1.5.5.
     */
    @Test
    void testOverGroupingSetsTheModifiersAnswerAsDuckDB() {
        assertEquals(GroupingPassTests.answer(engine, "SELECT id, dept FROM g GROUP BY id, dept UNION ALL "
                + "SELECT id, NULL FROM g GROUP BY id UNION ALL SELECT NULL, NULL"),
                GroupingPassTests.answer(engine, "SELECT * EXCLUDE (tag) FROM g GROUP BY ROLLUP (id, dept)"));
        assertEquals(GroupingPassTests.answer(engine, "SELECT id * 10, dept, tag FROM g GROUP BY id, dept, tag "
                + "UNION ALL SELECT NULL, NULL, NULL"), GroupingPassTests.answer(engine,
                        "SELECT g.* REPLACE (id * 10 "
                                + "AS id) FROM g GROUP BY GROUPING SETS ((id, dept, tag), ())"));
        assertEquals(12, ok(engine.execute("SELECT COLUMNS('d') FROM g GROUP BY CUBE (id, dept)")).rows().size());
        failsWith(engine.execute("SELECT * EXCLUDE (dept) FROM g GROUP BY ROLLUP (id, dept)"), Kind.INVALID,
                "Column \"tag\" must appear in the GROUP BY clause or be used in an aggregate function");
    }
}
