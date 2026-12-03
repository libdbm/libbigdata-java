package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link SQLInvariantEvaluator}: violations counted, a column predicate only, trailing input refused, then
 * three-valued logic and the rejected forms.
 */
class InvariantTests {

    // The rows {id: 1} and {id: -1}
    private static final Table IDS = ok(Table.rows("t", List.of(Map.of("id", 1L), Map.of("id", -1L))));
    private final SQLInvariantEvaluator evaluator = new SQLInvariantEvaluator();

    /**
     * A table of {@code id} 1, -1 and NULL, {@code s} 'a', NULL and 'b'.
     */
    private static Table mixed() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, true), Field.of("s", DataType.STRING,
                true)));
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var pair : List.of(Arrays.asList(1L, "a"), Arrays.asList(-1L, null), Arrays.asList(null, "b"))) {
            final var row = new HashMap<String, Object>();
            row.put("id", pair.getFirst());
            row.put("s", pair.get(1));
            rows.add(row);
        }
        return ok(Table.rows("t", rows, schema));
    }

    // Violations counted

    @Test
    void testSQLInvariantEvaluatorCountsOnlyDefinitiveViolations3VL() {
        // NOT(NULL) is NULL and WHERE drops it: an unknown result does not violate a CHECK constraint.
        final var t = ok(Table.of("t", List.of(ok(Columns.values("v", DataType.INT64, Arrays.asList(5L, -1L,
                null)))), new Schema(List.of(Field.of("v", DataType.INT64, true)))));
        assertEquals(1L, ok(evaluator.violations(t, "v >= 0")));
        assertEquals(0L, ok(evaluator.violations(t, "v >= -10")));
    }

    // The evaluator accepts only a column predicate

    @Test
    void testAPredicateCountsItsViolations() {
        assertEquals(1L, ok(evaluator.violations(IDS, "id > 0")));
    }

    @Test
    void testTextThatClosesTheParenthesesIsRejected() {
        // Spliced into `WHERE NOT (...)`, this would add its own clause.
        failsWith(evaluator.violations(IDS, "id > 0) AND (id IN (SELECT -1 AS one)"), Kind.INVALID,
                "Delta invariant \"id > 0) AND (id IN (SELECT -1 AS one)\" cannot be evaluated: SQL Parse Error");
    }

    @Test
    void testSubqueriesAndEXISTSAreRejected() {
        for (final var predicate : List.of("id IN (SELECT 1 AS one)", "id NOT IN (SELECT -1 AS one)")) {
            failsWith(evaluator.violations(IDS, predicate), Kind.INVALID);
        }
    }

    // Trailing input

    @Test
    void testACHECKConstraintWithTrailingWhitespace() {
        final var table = ok(Table.rows("c", List.of(Map.of("dept", "x"), Map.of("dept", "y")),
                new Schema(List.of(Field.of("dept", DataType.STRING)))));
        assertEquals(1L, ok(evaluator.violations(table, "dept <> 'x' ")));
    }

    // Three-valued logic and the rejected forms

    @Test
    void testAnUnknownResultIsNoViolation() {
        final var t = mixed();
        assertEquals(1L, ok(evaluator.violations(t, "id > 0")));
        assertEquals(0L, ok(evaluator.violations(t, "NULL")));
        assertEquals(0L, ok(evaluator.violations(t, "TRUE")));
        assertEquals(3L, ok(evaluator.violations(t, "FALSE")));
        assertEquals(1L, ok(evaluator.violations(t, "id IS NOT NULL")));
        assertEquals(1L, ok(evaluator.violations(t, "NOT id > 0")));
        failsWith(evaluator.violations(t, "id / 0 > 1"), Kind.INVALID,
                "Delta invariant \"id / 0 > 1\" cannot be evaluated: division by zero");
    }

    @Test
    void testAPerRowExpressionIsEvaluated() {
        final var t = mixed();
        assertEquals(1L, ok(evaluator.violations(t, "id IN (1, 2)")));
        assertEquals(2L, ok(evaluator.violations(t, "CASE WHEN id > 0 THEN TRUE ELSE FALSE END")));
        assertEquals(1L, ok(evaluator.violations(t, "CAST(id AS VARCHAR) = '1'")));
        assertEquals(1L, ok(evaluator.violations(t, "UPPER(s) = 'A'")));
        assertEquals(1L, ok(evaluator.violations(t, "id BETWEEN 0 AND 5")));
        assertEquals(1L, ok(evaluator.violations(t, "s LIKE 'a%'")));
        assertEquals(1L, ok(evaluator.violations(t, "-id < 0")));
        assertEquals(1L, ok(evaluator.violations(t, "delta_invariant_target.id > 0")));
    }

    @Test
    void testAPredicateThatReadsMoreThanTheRowIsRejected() {
        final var t = mixed();
        for (final var predicate : List.of("id IN (SELECT 1 AS one)", "id NOT IN (SELECT -1 AS one)",
                "EXISTS (SELECT 1)", "(SELECT 1) = 1")) {
            assertEquals("Delta invariant \"" + predicate + "\" cannot be evaluated: only column predicates are "
                    + "allowed", failsWith(evaluator.violations(t, predicate), Kind.INVALID).message());
        }
        // A bare star is no expression, so it fails to parse.
        assertEquals("Delta invariant \"*\" cannot be evaluated: SQL Parse Error at line 1, column 1: \"(\" expected",
                failsWith(evaluator.violations(t, "*"), Kind.INVALID).message());
    }

    @Test
    void testWhatTheEngineRefusesIsInvalid() {
        final var t = mixed();
        assertEquals("Delta invariant \"SUM(id) > 0\" cannot be evaluated: An aggregate function is not allowed "
                + "in WHERE; use HAVING", failsWith(evaluator.violations(t, "SUM(id) > 0"), Kind.INVALID).message());
        assertEquals("Delta invariant \"COUNT(*) > 0\" cannot be evaluated: An aggregate function is not allowed "
                + "in WHERE; use HAVING", failsWith(evaluator.violations(t, "COUNT(*) > 0"), Kind.INVALID).message());
        assertEquals("Delta invariant \"nope > 0\" cannot be evaluated: Unknown column: nope (for the string "
                + "'nope', use single quotes)",
                failsWith(evaluator.violations(t, "nope > 0"), Kind.INVALID)
                        .message());
        assertEquals("Delta invariant \"t.id > 0\" cannot be evaluated: Unknown column: t.id",
                failsWith(evaluator.violations(t, "t.id > 0"), Kind.INVALID).message());
        for (final var predicate : List.of("id > 0 ORDER BY id", "", "id >")) {
            assertTrue(failsWith(evaluator.violations(t, predicate), Kind.INVALID).message().startsWith(
                    "Delta invariant \"" + predicate + "\" cannot be evaluated: SQL Parse Error"), predicate);
        }
    }

    @Test
    void testANonBooleanPredicateIsInvalid() {
        // A CHECK constraint must be boolean, as in standard SQL.
        final var t = mixed();
        assertEquals("Delta invariant \"s\" cannot be evaluated: An invariant must be a boolean expression, not "
                + "string", failsWith(evaluator.violations(t, "s"), Kind.INVALID).message());
        assertEquals("Delta invariant \"id + 1\" cannot be evaluated: An invariant must be a boolean expression, "
                + "not int64", failsWith(evaluator.violations(t, "id + 1"), Kind.INVALID).message());
        assertEquals("Delta invariant \"UPPER(s)\" cannot be evaluated: An invariant must be a boolean expression, "
                + "not string", failsWith(evaluator.violations(t, "UPPER(s)"), Kind.INVALID).message());
        // A NULL predicate is unknown on every row, so it is no violation.
        assertEquals(0L, ok(evaluator.violations(t, "NULL")));
    }
}
