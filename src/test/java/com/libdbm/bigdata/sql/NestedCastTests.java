package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Casts between nested types, as DuckDB 1.5.5 casts them: part by part, a struct's members by name regardless of
 * case, refused before any row when there is no conversion, NULL under TRY_CAST at the part that fails; and the nested
 * values INSERT, UPDATE and MERGE write, cast to their column. Ported from the nested cases of Dart's
 * {@code cast_forms_test.dart}; its casts from text are in {@link NestedValueTests}.
 */
class NestedCastTests {

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Object> row(final String select) {
        return new ArrayList<>(ok(engine.execute("SELECT " + select)).rows().getFirst().values());
    }

    private List<List<Object>> rows(final String sql) {
        return ok(engine.execute(sql)).rows().stream().map(row -> (List<Object>) new ArrayList<>(row.values()))
                .toList();
    }

    // A map of the alternating keys and values, NULL allowed.
    private static Map<Object, Object> map(final Object... pairs) {
        final var out = new HashMap<Object, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put(pairs[i], pairs[i + 1]);
        }
        return out;
    }

    @Test
    void testEachPartCastsAndAStructMatchesMembersByName() {
        assertEquals(List.of(List.of(1L, 2L), map("a", 1L, "b", null), map("k", 1.5)), row(
                "CAST(['1', '2'] AS BIGINT[]), CAST({'A': '1', 'c': 2} AS STRUCT(a BIGINT, b VARCHAR)), "
                        + "CAST(MAP {'k': 1.5} AS MAP(VARCHAR, DOUBLE))"));
        assertEquals("STRUCT(a BIGINT, b VARCHAR)", row(
                "TYPEOF(CAST({'A': '1', 'c': 2} AS STRUCT(a BIGINT, b VARCHAR)))").getFirst());
    }

    @Test
    void testTRYCASTGivesNULLForEachPartThatDoesNotConvert() {
        assertEquals(Arrays.asList(Arrays.asList(1L, null), map("a", 1L, "b", null), map(1L, null), null, null),
                row("TRY_CAST(['1', 'x'] AS INTEGER[]), "
                        + "TRY_CAST({'a': '1', 'b': 'x'} AS STRUCT(a INTEGER, b INTEGER)), "
                        + "TRY_CAST(MAP {'1': 'x'} AS MAP(INTEGER, INTEGER)), "
                        + "TRY_CAST(MAP {'y': '1'} AS MAP(INTEGER, INTEGER)), TRY_CAST([1] AS STRUCT(a INTEGER))"));
    }

    @Test
    void testTRYCASTGivesNULLForAPartOfAnotherKind() {
        assertEquals(List.of(map("a", null)), row("TRY_CAST({'a': [1]} AS STRUCT(a STRUCT(b INTEGER)))"));
    }

    @Test
    void testTRYCASTKeepsTheErrorsThatAreNoConversion() {
        failsWith(engine.execute("SELECT TRY_CAST(MAP {'1': 2, '01': 3} AS MAP(INTEGER, INTEGER))"), Kind.INVALID,
                "Map keys must be unique");
        failsWith(engine.execute("SELECT TRY_CAST({'a': 1} AS STRUCT(b INTEGER))"), Kind.INVALID,
                "STRUCT to STRUCT cast must have at least one matching member");
    }

    @Test
    void testACastWithNoConversionIsRefusedBeforeAnyRow() {
        ok(engine.execute("CREATE TABLE q (v VARCHAR)"));
        failsWith(engine.execute("SELECT CAST([v] AS STRUCT(a INTEGER)) FROM q"), Kind.INVALID,
                "Cannot CAST a list(string) to struct(a int32): there is no conversion");
        failsWith(engine.execute("SELECT CAST({'a': [v]} AS STRUCT(a DATE)) FROM q"), Kind.INVALID,
                "Cannot CAST");
        failsWith(engine.execute("SELECT CAST({'a': v} AS STRUCT(b INTEGER)) FROM q"), Kind.INVALID,
                "at least one matching member");
        failsWith(engine.execute("SELECT CAST(['x'] AS INTEGER[])"), Kind.INVALID, "x");
    }

    @Test
    void testTRYCASTIsWrittenTRYCASTInEXPLAIN() {
        ok(engine.execute("CREATE TABLE q (v VARCHAR)"));
        final var plan = ok(engine.execute("EXPLAIN SELECT TRY_CAST([v] AS INTEGER[]) AS l FROM q")).rows()
                .stream().map(row -> String.valueOf(row.get("step"))).toList();
        assertTrue(plan.stream().anyMatch(step -> step.contains("TRY_CAST([q.v] AS INTEGER[])")), plan.toString());
    }

    @Test
    void testINSERTUPDATEAndMERGECastAWrittenValueToItsColumn() {
        ok(engine.execute("CREATE TABLE n (id BIGINT, l BIGINT[], s STRUCT(a BIGINT, b VARCHAR), "
                + "m MAP(VARCHAR, DOUBLE))"));
        ok(engine.execute("INSERT INTO n VALUES (1, [1, 2], {'A': 1}, MAP {'k': 1})"));
        assertEquals(List.of(List.of(1L, List.of(1L, 2L), map("a", 1L, "b", null), map("k", 1.0))), rows(
                "SELECT * FROM n"));
        ok(engine.execute("UPDATE n SET l = [3], s = {'b': 'x'}, m = MAP {'j': 2} WHERE id = 1"));
        assertEquals(List.of(List.of(1L, List.of(3L), map("a", null, "b", "x"), map("j", 2.0))), rows(
                "SELECT * FROM n"));
        ok(engine.execute("MERGE INTO n USING (SELECT 1 AS id UNION ALL SELECT 2) src ON n.id = src.id "
                + "WHEN MATCHED THEN UPDATE SET l = [4, 5] "
                + "WHEN NOT MATCHED THEN INSERT VALUES (src.id, [6], {'a': 7}, MAP {'i': 8})"));
        assertEquals(List.of(List.of(1L, List.of(4L, 5L), map("a", null, "b", "x"), map("j", 2.0)), List.of(2L,
                List.of(6L), map("a", 7L, "b", null), map("i", 8.0))), rows("SELECT * FROM n ORDER BY id"));
        ok(engine.execute("INSERT INTO n SELECT 9, [1], {'A': 2}, MAP {'z': 3}"));
        assertEquals(List.of(List.of(9L, List.of(1L), map("a", 2L, "b", null), map("z", 3.0))), rows(
                "SELECT * FROM n WHERE id = 9"));
        failsWith(engine.execute("INSERT INTO n VALUES (3, ['a'], NULL, NULL)"), Kind.INVALID, "a");
        assertNull(rows("SELECT * FROM n WHERE id = 3").stream().findFirst().orElse(null));
    }

    // A TRY_CAST with no conversion of the shape is a NULL of the whole target type, its children kept.
    @Test
    void testATRYCASTWithNoConversionIsANullOfTheTargetType() {
        assertEquals(List.of("INTEGER[]", "STRUCT(a INTEGER)", "MAP(INTEGER, INTEGER)"), new ArrayList<>(ok(engine
                .execute("SELECT TYPEOF(TRY_CAST(1 AS INTEGER[])) AS a, TYPEOF(TRY_CAST([1] AS STRUCT(a INTEGER))) "
                        + "AS b, TYPEOF(TRY_CAST([1] AS MAP(INTEGER, INTEGER))) AS c"))
                .rows().getFirst().values()));
    }

    // A BLOB is named BLOB, alone and inside a nested type, as DuckDB names it.
    @Test
    void testTYPEOFNamesABLOB() {
        assertEquals(List.of("BLOB", "BLOB[]", "MAP(BLOB, INTEGER)"), new ArrayList<>(ok(engine.execute(
                "SELECT TYPEOF(CAST('a' AS BLOB)) AS a, TYPEOF([CAST('a' AS BLOB)]) AS b, "
                        + "TYPEOF(MAP {CAST('a' AS BLOB): 1}) AS c"))
                .rows().getFirst().values()));
    }
}
