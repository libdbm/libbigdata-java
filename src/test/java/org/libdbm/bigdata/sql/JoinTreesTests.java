package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.sql.parser.SQLParser;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.CTETests.row;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Parenthesized join trees, nested joins and FETCH without a count, each answering as DuckDB 1.4 does.
 */
class JoinTreesTests {

    private SQLEngine engine;

    /**
     * The loop's statements and their rows.
     */
    static Stream<Arguments> statements() {
        return Stream.of(
                Arguments.of("SELECT * FROM (a JOIN b ON a.id = b.id)", List.of("1|x|1|10")),
                Arguments.of("SELECT * FROM a JOIN (b JOIN d ON b.id = d.id) ON a.id = b.id",
                        List.of("1|x|1|10|1|100")),
                Arguments.of("SELECT * FROM a JOIN b JOIN d ON b.id = d.id ON a.id = b.id",
                        List.of("1|x|1|10|1|100")),
                Arguments.of("SELECT * FROM a LEFT JOIN b JOIN d ON b.id = d.id ON a.id = b.id ORDER BY a.id",
                        List.of("1|x|1|10|1|100", "2|y|null|null|null|null")),
                Arguments.of("SELECT * FROM (a LEFT JOIN b ON a.id = b.id) JOIN d ON a.id = d.id ORDER BY a.id",
                        List.of("1|x|1|10|1|100", "2|y|null|null|2|200")),
                // Left to right still, where no condition follows the right side.
                Arguments.of("SELECT a.id, d.m FROM a CROSS JOIN b JOIN d ON a.id = d.id WHERE b.id = 3 ORDER BY a.id",
                        List.of("1|100", "2|200")),
                Arguments.of("SELECT a.id, b.n, d.m FROM a JOIN b ON a.id = b.id JOIN d ON a.id = d.id",
                        List.of("1|10|100")),
                Arguments.of("SELECT id FROM a ORDER BY id FETCH FIRST ROW ONLY", List.of("1")),
                Arguments.of("SELECT id FROM a ORDER BY id FETCH NEXT ROWS ONLY", List.of("1")),
                Arguments.of("SELECT id FROM a ORDER BY id FETCH FIRST 2 ROWS ONLY", List.of("1", "2")));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("a", ok(Table.rows("a", List.of(row("id", 1L, "s", "x"), row("id", 2L, "s", "y"))))));
        ok(engine.register("b", ok(Table.rows("b", List.of(row("id", 1L, "n", 10L), row("id", 3L, "n", 30L))))));
        ok(engine.register("d", ok(Table.rows("d", List.of(row("id", 1L, "m", 100L), row("id", 2L, "m", 200L))))));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * Each row's values joined by {@code |}, a NULL as {@code null}.
     */
    private List<String> rows(final String sql) {
        final var table = ok(engine.execute(sql));
        return table.rows().stream().map(row -> row.values().stream().map(String::valueOf)
                .collect(Collectors.joining("|"))).toList();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("statements")
    void testNamedByTheLoop(final String sql, final List<String> want) {
        assertEquals(want, rows(sql));
    }

    @Test
    void testAJoinWhoseONFollowsANestedJoinItLacksIsAnError() {
        failsWith(engine.execute("SELECT * FROM a JOIN b JOIN d ON b.id = d.id"), Kind.INVALID);
    }

    @Test
    void testJoinTreesAnswer() {
        failsWith(engine.execute("SELECT * FROM a JOIN b JOIN d ON b.id = d.id"), Kind.INVALID,
                "INNER JOIN needs ON or USING (write CROSS JOIN for every pairing of rows)");
        // A parenthesized join tree takes no alias.
        failsWith(engine.execute("SELECT * FROM (a JOIN b ON a.id = b.id) j"), Kind.INVALID,
                "SQL Parse Error at line 1, column 41: end of input expected");
        assertEquals(List.of("1|x|1|10"), rows("SELECT * FROM ((a JOIN b ON a.id = b.id))"));
        assertEquals(List.of("1|x|10|100"), rows("SELECT * FROM a JOIN (b JOIN d USING (id)) USING (id)"));
        assertEquals(List.of("1|x", "2|y"), rows("SELECT * FROM (a)"));
        assertEquals(List.of("1"), rows("SELECT * FROM (VALUES (1) v)"));
        assertEquals(List.of("1|x|1|10"), rows("SELECT * FROM (a JOIN b ON a.id = b.id) TABLESAMPLE 100%"));
        assertEquals(List.of("1|x|10"), rows("SELECT a.*, b.n FROM a JOIN (b JOIN d ON b.id = d.id) ON a.id = b.id"));
        assertEquals(List.of("1|x|1|10|1|100"), rows("SELECT * FROM a, (b JOIN d ON b.id = d.id) WHERE a.id = b.id"));
        assertEquals(List.of("1|x|1|10|1|100", "1|x|1|10|2|200"),
                rows("SELECT * FROM a JOIN (b CROSS JOIN d) ON a.id = b.id ORDER BY d.id"));
        failsWith(engine.execute("SELECT * FROM a NATURAL JOIN b JOIN d ON b.id = d.id ON true"), Kind.INVALID,
                "A NATURAL join takes no ON or USING and is not CROSS");
        failsWith(engine.execute("SELECT * FROM a JOIN b JOIN d ON b.id = d.id USING (id)"), Kind.INVALID,
                "Ambiguous column \"id\"");
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void testALongChainOfCROSSJOINsParsesInTime() {
        // Each join of the chain is read once, so the time does not double with each CROSS JOIN.
        ok(new SQLParser().parse("SELECT * FROM a0" + " CROSS JOIN a".repeat(40)));
    }
}
