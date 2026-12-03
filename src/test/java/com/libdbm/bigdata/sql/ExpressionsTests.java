package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Expressions: unary operators and NOT, unsupported functions failing closed, and LIKE and NOT LIKE.
 */
class ExpressionsTests {

    private SQLEngine engine;

    /**
     * Whether {@code text} matches {@code pattern}, code point by code point: {@code %} any run, {@code _} one.
     */
    private static boolean like(final int[] text, final int index, final int[] pattern, final int position) {
        if (position == pattern.length) {
            return index == text.length;
        }
        if (pattern[position] == '%') {
            for (var i = index; i <= text.length; i++) {
                if (like(text, i, pattern, position + 1)) {
                    return true;
                }
            }
            return false;
        }
        return index < text.length && (pattern[position] == '_' || pattern[position] == text[index])
                && like(text, index + 1, pattern, position + 1);
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
        final var table = Table.of("t", List.of(
                IntegerColumn.of("x", DataType.INT64, List.of(-10L, -3L, 2L, 7L), false).value(),
                StringColumn.of("s", List.of("a.b", "acb", "axb", "ab"), false).value(),
                BoolColumn.of("f", List.of(true, false, true, false), false).value()),
                new Schema(List.of(Field.of("x", DataType.INT64, false), Field.of("s", DataType.STRING, false),
                        Field.of("f", DataType.BOOLEAN, false))))
                .value();
        ok(engine.register("t", table));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    // unary expressions work (not silent NULL)

    private List<Object> column(final String sql, final String name) {
        return ok(engine.execute(sql)).column(name).value().orElseThrow().values();
    }

    @Test
    void testWhereWithANegativeLiteral() {
        assertEquals(List.of(-3L, 2L, 7L), column("SELECT x FROM t WHERE x > -5", "x"));
    }

    @Test
    void testWhereNotBoolColumn() {
        assertEquals(List.of(-3L, 7L), column("SELECT x FROM t WHERE NOT f", "x"));
    }

    @Test
    void testNOTOfANumberIsInvalidAConditionMustBeBoolean() {
        // NOT of a number, a number beside AND and a condition that is not boolean each have their message.
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            for (final var sql : List.of("SELECT id FROM t WHERE NOT (age - 30) ORDER BY id",
                    "SELECT id, NOT (age - 30) FROM t ORDER BY id")) {
                failsWith(fixture.execute(sql), Kind.INVALID, "Cannot compare an int32 with a boolean");
            }
            failsWith(fixture.execute("SELECT id FROM t WHERE age > 1 AND id"), Kind.INVALID,
                    "An operand of AND must be boolean, not int32; compare it (for example x <> 0)");
            failsWith(fixture.execute("SELECT id FROM t WHERE age"), Kind.INVALID,
                    "A condition must be boolean, not int32; compare it (for example x <> 0)");
            failsWith(fixture.execute("SELECT CASE WHEN id THEN 'y' ELSE 'n' END AS c FROM t"), Kind.INVALID,
                    "A CASE WHEN condition must be boolean, not int32; compare it (for example x <> 0)");
            failsWith(fixture.execute("SELECT dept FROM t GROUP BY dept HAVING COUNT(*)"), Kind.INVALID,
                    "A condition must be boolean, not int64; compare it (for example x <> 0)");
            failsWith(fixture.execute("SELECT 1 FROM t JOIN u ON t.id"), Kind.INVALID,
                    "A condition must be boolean, not int32; compare it (for example x <> 0)");
            // The comparison and an explicit CAST still work.
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE NOT (age - 30 <> 0) ORDER BY id"));
            assertEquals(List.of(List.of(1L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE CAST(age - 30 AS BOOLEAN) = false ORDER BY id"));
        }
    }

    @Test
    void testNOTFollowsThreeValuedLogic() {
        try (var fixture = JoinTests.correctness(EngineOptions.defaults())) {
            assertEquals(List.of(Arrays.asList(false, true, null)),
                    JoinTests.values(fixture, "SELECT NOT TRUE, NOT FALSE, NOT NULL"));
            assertEquals(List.of(List.of(2L)), JoinTests.values(fixture,
                    "SELECT id FROM t WHERE NOT (age > 25) ORDER BY id"));
        }
    }

    // fail closed on unsupported expressions / functions

    @Test
    void testNotOverAComparison() {
        assertEquals(List.of(-10L, -3L), column("SELECT x FROM t WHERE NOT (x > 0)", "x"));
    }

    @Test
    void testAnUnknownScalarFunctionIsRejectedAtPlanning() {
        failsWith(engine.execute("SELECT bogusfn(x) FROM t"), Kind.INVALID, "BOGUSFN");
    }

    @Test
    void testLIKEAndNOTLIKETakeTextWhenPlanned() {
        // As in the standard, DuckDB and PostgreSQL: a number or a date is not matched by its text.
        failsWith(engine.execute("SELECT 1.50 LIKE '15%' FROM t"), Kind.INVALID,
                "LIKE takes text, not decimal; CAST it to VARCHAR");
        failsWith(engine.execute("SELECT x FROM t WHERE x LIKE '1%'"), Kind.INVALID,
                "LIKE takes text, not int64; CAST it to VARCHAR");
        failsWith(engine.execute("SELECT s FROM t WHERE s NOT LIKE 5"), Kind.INVALID,
                "NOT LIKE takes text, not int32; CAST it to VARCHAR");
        failsWith(engine.execute("SELECT DATE '2024-01-02' LIKE '%00:00%' FROM t"), Kind.INVALID,
                "LIKE takes text, not date; CAST it to VARCHAR");
        failsWith(engine.execute("SELECT s FROM t WHERE f LIKE 't%'"), Kind.INVALID, "LIKE takes text, not boolean");
        // The NULL literal is no type, and an explicit CAST matches the text.
        assertEquals(Arrays.asList(null, null, null, null), column("SELECT s LIKE NULL AS m FROM t", "m"));
        assertEquals(List.of(-10L), column("SELECT x FROM t WHERE CAST(x AS VARCHAR) LIKE '-1%'", "x"));
    }

    /**
     * LIKE over text and NULL still answers.
     */
    @Test
    void testLIKEOverTextAndNULLStillAnswers() {
        assertEquals(true, ok(engine.execute("SELECT 'abc' LIKE 'a%' AS v")).rows().getFirst().get("v"));
        assertNull(ok(engine.execute("SELECT NULL LIKE 'a%' AS v")).rows().getFirst().get("v"));
        assertEquals(true, ok(engine.execute("SELECT CAST(1.50 AS VARCHAR) LIKE '1.5%' AS v")).rows().getFirst()
                .get("v"));
    }

    /**
     * LIKE and NOT LIKE over each pattern: over 600 random words of a, b, é, an emoji, n, 1, 7, % and _
     * ({@code Random(150)}), one in ten NULL, against a code point matcher.
     */
    @ParameterizedTest(name = "LIKE ''{0}'' and NOT LIKE")
    @ValueSource(strings = {"ab", "", "a%", "\u00e9%", "\ud83d\ude00%", "%1", "%\ud83d\ude00", "%n1%",
            "%\u00e97%", "%", "%%", "a_", "_\ud83d\ude00%", "%a%b%", "n_7", "%_", "a%b", "_", "__%"})
    void testLIKEAndNOTLIKE(final String pattern) {
        final var random = new Random(150);
        final var alphabet = List.of("a", "b", "\u00e9", "\ud83d\ude00", "n", "1", "7", "%", "_");
        final var values = new ArrayList<String>();
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 600; i++) {
            String word = null;
            if (random.nextInt(10) != 0) {
                final var out = new StringBuilder();
                final var length = random.nextInt(6);
                for (var j = 0; j < length; j++) {
                    out.append(alphabet.get(random.nextInt(alphabet.size())));
                }
                word = out.toString();
            }
            values.add(word);
            final var row = new HashMap<String, Object>();
            row.put("id", (long) i);
            row.put("s", word);
            rows.add(row);
        }
        ok(engine.register("w", ok(Table.rows("w", rows, new Schema(List.of(Field.of("id", DataType.INT64),
                Field.of("s", DataType.STRING)))))));
        for (final var negated : List.of(false, true)) {
            final var sql = "SELECT id FROM w WHERE s " + (negated ? "NOT " : "") + "LIKE '"
                    + pattern.replace("'", "''") + "' ORDER BY id";
            final var want = new ArrayList<Object>();
            for (var i = 0; i < values.size(); i++) {
                final var text = values.get(i);
                if (text != null
                        && like(text.codePoints().toArray(), 0, pattern.codePoints().toArray(), 0) != negated) {
                    want.add((long) i);
                }
            }
            assertEquals(want, column(sql, "id"), sql);
        }
    }

    // LIKE escapes regex metacharacters

    @Test
    void testABMatchesOnlyTheLiteralDotNotAnyChar() {
        assertEquals(List.of("a.b"), column("SELECT s FROM t WHERE s LIKE 'a.b'", "s"));
    }

    @Test
    void testABSingleCharWildcardMatchesABAcbAxbButNotAb() {
        assertEquals(List.of("a.b", "acb", "axb"), column("SELECT s FROM t WHERE s LIKE 'a_b'", "s"));
    }

    @Test
    void testABAnyRunWildcardMatchesAllABIncludingEmpty() {
        assertEquals(List.of("a.b", "acb", "axb", "ab"), column("SELECT s FROM t WHERE s LIKE 'a%b'", "s"));
    }
}
