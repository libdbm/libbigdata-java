package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ORDER BY: boolean ordering and DuckDB's defaults, ordinal positions, text and binary columns, qualified keys, USING
 * keys and IN as DuckDB answers them, the case of a direction keyword, the order of -0.0, NaN and NULL, code point
 * order for strings, and an alias inside an ORDER BY expression.
 */
class OrderTests {

    private SQLEngine engine;

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<Object> column(final String sql, final String name) {
        return query(sql).column(name).value().orElseThrow().values();
    }

    // ordinal positions: k and v

    private void ordinal() {
        ok(engine.register("t", ok(Table.of("t", List.of(ok(StringColumn.of("k", List.of("a", "b", "a", "c"), false)),
                ok(IntegerColumn.of("v", DataType.INT64, List.of(3L, 1L, 4L, 2L), false))),
                new Schema(List.of(Field.of("k", DataType.STRING), Field.of("v", DataType.INT64, false)))))));
    }

    @Test
    void testORDERBYTakesANameNotAPosition() {
        ordinal();
        for (final var sql : List.of("SELECT k, v FROM t ORDER BY 2 DESC", "SELECT * FROM t ORDER BY 1, 2",
                "SELECT k, v FROM t ORDER BY k, 2")) {
            failsWith(engine.execute(sql), Kind.INVALID, "ORDER BY position");
        }
        failsWith(engine.execute("SELECT k, v FROM t ORDER BY 2 DESC"), Kind.INVALID,
                "ORDER BY position 2 is not supported: sort by a column name or expression");
        assertEquals(List.of(4L, 3L, 2L, 1L), column("SELECT k, v FROM t ORDER BY v DESC", "v"));
    }

    @Test
    void testORDERBYANameAfterASetOperation() {
        ordinal();
        assertEquals(List.of(14L, 13L),
                column("SELECT v FROM t UNION ALL SELECT v + 10 FROM t ORDER BY v DESC LIMIT 2", "v"));
    }

    @Test
    void testORDERBYASelectAliasSortsByItsExpression() {
        ordinal();
        assertEquals(List.of(10L, 20L, 30L, 40L), column("SELECT k, v * 10 AS w FROM t ORDER BY w", "w"));
    }

    @Test
    void testORDERBYNamesUnderSELECT() {
        ordinal();
        assertEquals(List.of(3L, 4L, 1L, 2L), column("SELECT * FROM t ORDER BY k, v", "v"));
    }

    @Test
    void testAJoinWithASharedColumnNameSortsByName() {
        ok(engine.register("p", ok(Table.rows("p", List.of(row("id", 2L, "dept", "eng", "name", "Bo"),
                row("id", 1L, "dept", "eng", "name", "Ann"))))));
        ok(engine.register("d", ok(Table.rows("d", List.of(row("dept", "eng", "name", "Eng"))))));
        for (final var join : List.of("USING (dept)", "ON p.dept = d.dept")) {
            failsWith(engine.execute("SELECT * FROM p JOIN d " + join + " ORDER BY 1"), Kind.INVALID,
                    "ORDER BY position");
            assertEquals(List.of(1L, 2L), column("SELECT * FROM p JOIN d " + join + " ORDER BY id", "id"), join);
        }
    }

    // An alias shadows the input column of its name, a column the list
    // renames is carried to the sort, and a negative or non-integer literal is a constant key, not a position.
    @Test
    void testORDERBYReadsTheSelectListFirst() {
        ordinal();
        assertEquals(List.of(1L, 2L, 3L, 4L), column("SELECT v AS k FROM t ORDER BY k", "k"));
        assertEquals(List.of("a", "a", "b", "c"), column("SELECT k AS j FROM t ORDER BY k", "j"));
        assertEquals(List.of(40L, 30L, 20L, 10L), column("SELECT v * 10 AS w FROM t ORDER BY w + 1 DESC", "w"));
        assertEquals(List.of("a", "b", "a", "c"), column("SELECT k FROM t ORDER BY -1", "k"));
        assertEquals(List.of(3L, 1L, 4L, 2L), column("SELECT k, v FROM t ORDER BY 2.5", "v"));
        assertEquals(List.of("c", "b", "a", "a"), column("SELECT k FROM t ORDER BY UPPER(k) DESC, v", "k"));
        assertEquals(List.of(3L, 4L, 1L, 2L),
                column("SELECT k, v FROM t ORDER BY CASE WHEN v > 2 THEN 0 ELSE 1 END, v", "v"));
        assertEquals(List.of("c", "a", "b", "a"), column("SELECT k FROM t ORDER BY v IN (1, 4), v", "k"));
    }

    @Test
    void testORDERBYOverAGroupedQuery() {
        ordinal();
        assertEquals(List.of(row("k", "a", "c", 2L)),
                query("SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY COUNT(*) DESC, k LIMIT 1").rows());
        assertEquals(List.of(row("c", 1L), row("c", 1L), row("c", 2L)),
                query("SELECT COUNT(*) AS c FROM t GROUP BY k ORDER BY k DESC").rows());
        assertEquals(List.of(2L, 1L, 1L), column("SELECT COUNT(*) AS c FROM t GROUP BY t.k ORDER BY t.k", "c"));
        assertEquals(List.of("b", "c", "a"), column("SELECT k FROM t GROUP BY k ORDER BY MAX(v) - MIN(v), k", "k"));
        assertEquals(List.of("c", "a"), column("SELECT k FROM t GROUP BY k HAVING SUM(v) > 1 ORDER BY SUM(v)", "k"));
        assertEquals(List.of("c", "b", "a"), column("SELECT DISTINCT k FROM t ORDER BY k DESC", "k"));
        // A global aggregate: ORDER BY an aggregate makes the query one.
        assertEquals(List.of(1L), column("SELECT 1 AS one FROM t ORDER BY SUM(v)", "one"));
    }

    // The aggregate inside IN is carried to the sort, as standard SQL has it.
    @Test
    void testAnAggregateInsideINIsCarriedToTheSort() {
        ordinal();
        assertEquals(List.of("a", "b", "c"), column("SELECT k FROM t GROUP BY k ORDER BY SUM(v) IN (1, 2), k", "k"));
        assertEquals(List.of("a", "b", "c"), column("SELECT k FROM t GROUP BY k ORDER BY k IN ('c'), k", "k"));
    }

    @Test
    void testORDERBYAColumnOutsideTheOutputIsAnError() {
        ordinal();
        // Under DISTINCT ORDER BY must name an output column; elsewhere the column must exist.
        failsWith(engine.execute("SELECT DISTINCT k FROM t ORDER BY v"), Kind.INVALID, "Unknown column: v");
        failsWith(engine.execute("SELECT k FROM t GROUP BY k ORDER BY v"), Kind.INVALID, "Unknown column: v");
        failsWith(engine.execute("SELECT k, v FROM t ORDER BY nope"), Kind.INVALID,
                "Unknown column: nope (for the string 'nope', use single quotes)");
        failsWith(engine.execute("SELECT * FROM t ORDER BY nope"), Kind.INVALID, "Unknown column: nope");
        failsWith(engine.execute("SELECT k FROM t ORDER BY u.k"), Kind.INVALID, "Unknown column: u.k");
    }

    // A qualifier that names no table in FROM is refused, as standard SQL has it.
    @Test
    void testAnORDERBYQualifierThatNamesNoTableIsAnError() {
        ordinal();
        failsWith(engine.execute("SELECT * FROM t ORDER BY u.v"), Kind.INVALID, "Unknown column: u.v");
        failsWith(engine.execute("SELECT * FROM (SELECT k, v FROM t) s ORDER BY t.v"), Kind.INVALID,
                "Unknown column: t.v");
        assertEquals(List.of(4L, 3L, 2L, 1L), column("SELECT * FROM (SELECT k, v FROM t) s ORDER BY s.v DESC", "v"));
        assertEquals(List.of(1L, 2L, 3L, 4L), column("SELECT t.v FROM t ORDER BY t.v", "v"));
    }

    // A list orders element by element, as DuckDB orders it.
    @Test
    void testANestedValueSortsElementByElement() {
        final var children = List.of(Field.of("element", DataType.INT64));
        ok(engine.register("l", ok(Table.of("l", List.of(ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L),
                false)), ok(ListColumn.of("xs", DataType.LIST, List.of(List.of(3L, 1L), List.of(1L, 2L)), false))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.nested("xs", DataType.LIST,
                        children)))))));
        assertEquals(List.of(2L, 1L), column("SELECT id FROM l ORDER BY xs", "id"));
        assertEquals(List.of(1L), column("SELECT id FROM l ORDER BY xs DESC LIMIT 1", "id"));
    }

    // boolean ordering

    private void flags() {
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L, 4L), false)),
                ok(BoolColumn.of("flag", Arrays.asList(true, false, null, true)))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("flag", DataType.BOOLEAN)))))));
    }

    @Test
    void testABooleanComparisonOrdersFalseBeforeTrue() {
        flags();
        assertEquals(List.of(1L, 4L), column("SELECT id FROM t WHERE flag > false ORDER BY id", "id"));
        assertEquals(List.of(2L), column("SELECT id FROM t WHERE flag < true", "id"));
    }

    @Test
    void testMINAndMAXOfABooleanAreFalseAndTrue() {
        flags();
        assertEquals(List.of(row("lo", false, "hi", true)),
                query("SELECT MIN(flag) AS lo, MAX(flag) AS hi FROM t").rows());
    }

    @Test
    void testORDERBYABooleanSortsFalseTrueThenNulls() {
        flags();
        assertEquals(List.of(2L, 1L, 4L, 3L), column("SELECT id FROM t ORDER BY flag, id", "id"));
        assertEquals(List.of(1L, 4L, 2L),
                column("SELECT id FROM t WHERE flag IS NOT NULL ORDER BY flag DESC, id", "id"));
    }

    // DuckDB defaults

    private void defaults() {
        ok(engine.register("m", ok(Table.rows("m", List.of(row("i", 2L, "f", 2.5), row("i", 4L, "f", 0.5))))));
    }

    @Test
    void testNULLsSortLastInBothDirections() {
        defaults();
        ok(engine.register("n", ok(Table.rows("n", List.of(row("x", 1L), row("x", null), row("x", 3L))))));
        for (final var direction : List.of("ASC", "DESC")) {
            assertNull(column("SELECT x FROM n ORDER BY x " + direction, "x").getLast(), direction);
        }
        assertNull(column("SELECT x FROM n ORDER BY x DESC NULLS FIRST", "x").getFirst());
    }

    @Test
    void testALiteralWithAPointIsAnExactDECIMAL() {
        defaults();
        final var t = query("SELECT 0.1 + 0.2 AS s, 1.50 AS d, 1e3 AS e");
        assertEquals(DataType.DECIMAL, t.schema().field("s").orElseThrow().type());
        assertEquals(DataType.DECIMAL, t.schema().field("d").orElseThrow().type());
        assertEquals(2, t.schema().field("d").orElseThrow().scale());
        assertEquals(DataType.FLOAT64, t.schema().field("e").orElseThrow().type());
        final var row = t.rows().getFirst();
        assertEquals("0.3", String.valueOf(row.get("s")));
        assertEquals("1.50", String.valueOf(row.get("d")));
        assertEquals(1000.0, row.get("e"));
    }

    @Test
    void testADECIMALLiteralMeetsIntegerAndDoubleColumns() {
        defaults();
        final var t = query("SELECT i * 1.5 AS a, f * 1.5 AS b FROM m WHERE f > 0.75 ORDER BY i");
        assertEquals(DataType.DECIMAL, t.schema().field("a").orElseThrow().type());
        assertEquals(DataType.FLOAT64, t.schema().field("b").orElseThrow().type());
        final var row = t.rows().getFirst();
        assertEquals(1, t.rows().size());
        assertEquals("3.0", String.valueOf(row.get("a")));
        assertEquals(3.75, row.get("b"));
    }

    // Floats and nulls under each direction and placement: -0.0 ties 0.0, so the
    // input order decides, NaN sorts after every number, and NULLS FIRST or LAST holds whatever the
    // direction.
    @Test
    void testFloatsAndNullsSort() {
        ok(engine.register("n", ok(Table.of("n", List.of(
                ok(ListColumn.of("x", DataType.FLOAT64, Arrays.asList(1.0, null, -0.0, 0.0, Double.NaN, -1.5), true)),
                ok(StringColumn.of("y", Arrays.asList("p", null, "q", "p", "r", null)))),
                new Schema(List.of(Field.of("x", DataType.FLOAT64), Field.of("y", DataType.STRING)))))));
        assertEquals(Arrays.asList(-1.5, -0.0, 0.0, 1.0, Double.NaN, null), column("SELECT x FROM n ORDER BY x", "x"));
        assertEquals(Arrays.asList(Double.NaN, 1.0, -0.0, 0.0, -1.5, null),
                column("SELECT x FROM n ORDER BY x DESC", "x"));
        assertEquals(Arrays.asList(null, -1.5, -0.0, 0.0, 1.0, Double.NaN),
                column("SELECT x FROM n ORDER BY x NULLS FIRST", "x"));
        assertEquals(List.of(-1.5, -0.0, 0.0), column("SELECT x FROM n ORDER BY x ASC NULLS LAST LIMIT 3", "x"));
        assertEquals(List.of(row("y", null, "x", -1.5), row("y", null, "x", null), row("y", "r", "x", Double.NaN),
                row("y", "q", "x", -0.0), row("y", "p", "x", 1.0), row("y", "p", "x", 0.0)),
                query("SELECT y, x FROM n ORDER BY y DESC NULLS FIRST, x DESC").rows());
        assertEquals(List.of("r", "p"), column("SELECT y FROM n ORDER BY x DESC LIMIT 2", "y"));
        assertEquals(Arrays.asList(1.0, -0.0, Double.NaN, -1.5),
                column("SELECT x FROM n ORDER BY y, x LIMIT 4 OFFSET 1", "x"));
        // The same order from a typed float column, with 0.0 first in the input.
        ok(engine.register("f", ok(Table.of("f", List.of(ok(FloatColumn.of("x", DataType.FLOAT64,
                Arrays.asList(1.0, null, 0.0, -0.0, Double.NaN, -1.5)))),
                new Schema(List.of(Field.of("x", DataType.FLOAT64)))))));
        assertEquals(Arrays.asList(-1.5, 0.0, -0.0, 1.0, Double.NaN, null), column("SELECT x FROM f ORDER BY x", "x"));
        assertEquals(Arrays.asList(Double.NaN, 1.0, 0.0, -0.0, -1.5, null),
                column("SELECT x FROM f ORDER BY x DESC", "x"));
    }

    // text columns

    @Test
    void testORDERBYFollowsCodePointOrder() {
        // U+E000 sorts after a character past U+FFFF in UTF-16 order (String.compareTo) and before it in code point
        // order, which the engine uses, as DuckDB does.
        final var values = Arrays.asList("b", "\ue000", null, "\uD83D\uDE00", "a", "b", "\u00e9");
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < values.size(); i++) {
            rows.add(row("i", (long) i, "s", values.get(i)));
        }
        final var table = ok(Table.rows("t", rows));
        assertInstanceOf(StringColumn.class, table.column("s").value().orElseThrow());
        ok(engine.register("t", table));
        final var sorted = new ArrayList<Object>(List.of("a", "b", "b", "\u00e9", "\ue000", "\uD83D\uDE00"));
        final var ascending = new ArrayList<Object>(sorted);
        ascending.add(null);
        assertEquals(ascending, column("SELECT s FROM t ORDER BY s", "s"));
        // DESC puts nulls last too by default, as in DuckDB.
        Collections.reverse(sorted);
        final var descending = new ArrayList<Object>(sorted);
        descending.add(null);
        assertEquals(descending, column("SELECT s FROM t ORDER BY s DESC", "s"));
    }

    @Test
    void testORDERBYComparesBytes() {
        ok(engine.register("b", ok(Table.of("b", List.of(ok(ListColumn.of("x", DataType.BINARY,
                Arrays.asList(new byte[]{2, 3}, new byte[]{1}, new byte[]{2}, null), true))),
                new Schema(List.of(Field.of("x", DataType.BINARY, true)))))));
        final var values = column("SELECT x FROM b ORDER BY x", "x");
        assertEquals(4, values.size());
        assertArrayEquals(new byte[]{1}, (byte[]) values.getFirst());
        assertArrayEquals(new byte[]{2}, (byte[]) values.get(1));
        assertArrayEquals(new byte[]{2, 3}, (byte[]) values.get(2));
        assertNull(values.get(3));
    }

    // binary columns

    private void duck() {
        ok(engine.register("t", ok(Table.rows("t", List.of(row("a", 1L, "b", 10L), row("a", 2L, "b", null),
                row("a", 3L, "b", 30L), row("a", null, "b", 40L))))));
        ok(engine.register("u", ok(Table.rows("u", List.of(row("a", 1L, "c", 100L), row("a", 3L, "c", 300L),
                row("a", 5L, "c", 500L))))));
    }

    // matches DuckDB on qualified ORDER BY, USING keys and IN

    @Test
    void testORDERBYUASortsByUAWhenTAIsAlsoOutputAsA() {
        duck();
        assertEquals(Arrays.asList(100L, 300L, 500L, null, null),
                column("SELECT t.a, u.c FROM t FULL JOIN u ON t.a = u.a ORDER BY u.a", "c"));
    }

    @Test
    void testRIGHTJOINUSINGReturnsTheRightKeyForRightOnlyRows() {
        duck();
        assertEquals(List.of(1L, 3L, 5L), column("SELECT a, c FROM t RIGHT JOIN u USING (a) ORDER BY c", "a"));
    }

    @Test
    void testFULLJOINUSINGCoalescesTheKey() {
        duck();
        final var texts = new HashSet<String>();
        for (final var row : query("SELECT a, b, c FROM t FULL JOIN u USING (a)").rows()) {
            texts.add(row.get("a") + "," + row.get("b") + "," + row.get("c"));
        }
        assertEquals(Set.of("1,10,100", "2,null,null", "3,30,300", "5,null,500", "null,40,null"), texts);
    }

    @Test
    void testADateColumnINAListOfDateStrings() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var day = 1; day <= 9; day++) {
            rows.add(row("dt", LocalDate.of(2024, 1, day).atStartOfDay().toInstant(ZoneOffset.UTC)));
        }
        ok(engine.register("d", ok(Table.rows("d", rows))));
        assertEquals(List.of(2L), column("SELECT COUNT(*) AS n FROM d WHERE CAST(dt AS DATE) IN ('2024-01-05', "
                + "'2024-01-06')", "n"));
        assertEquals(List.of(2L), column("SELECT COUNT(*) AS n FROM d WHERE dt IN ('2024-01-05 00:00:00', "
                + "'2024-01-07')", "n"));
    }

    @Test
    void testORDERBYTASortsByTAWhenBIsOutputAsA() {
        ok(engine.register("t", ok(Table.rows("t", List.of(row("a", 1L, "b", 10L), row("a", 2L, "b", null),
                row("a", 3L, "b", 30L), row("a", null, "b", 40L))))));
        assertEquals(Arrays.asList(10L, null, 30L, 40L), column("SELECT b AS a FROM t ORDER BY t.a", "a"));
    }

    private void ints() {
        ok(engine.register("t", ok(Table.of("t", List.of(ok(IntegerColumn.of("n", DataType.INT64,
                List.of(3L, 1L, 2L), false))), new Schema(List.of(Field.of("n", DataType.INT64, false)))))));
    }

    // ORDER BY direction case

    @Test
    void testLowercaseAscSortsAscending() {
        ints();
        assertEquals(List.of(1L, 2L, 3L), column("SELECT n FROM t ORDER BY n asc", "n"));
    }

    @Test
    void testLowercaseDescSortsDescending() {
        ints();
        assertEquals(List.of(3L, 2L, 1L), column("SELECT n FROM t ORDER BY n desc", "n"));
    }

    @Test
    void testBareORDERBYDefaultsAscending() {
        ints();
        assertEquals(List.of(1L, 2L, 3L), column("SELECT n FROM t ORDER BY n", "n"));
    }

    private void pairs() {
        ok(engine.register("u", ok(Table.rows("u", List.of(row("id", 1L, "name", "u1"),
                row("id", 2L, "name", "u2"))))));
        ok(engine.register("t", ok(Table.rows("t", List.of(row("id", 20L, "name", "t2"),
                row("id", 10L, "name", "t1"))))));
    }

    // A qualified key over a SELECT list whose outputs share its bare name, bound to its own column, as DuckDB binds
    // it; expectations are DuckDB's.

    private List<List<Object>> values(final String sql) {
        return query(sql).rows().stream().map(each -> List.copyOf(each.values())).toList();
    }

    @Test
    void testAQualifiedKeySortsByItsColumnWhenTwoOutputsShareItsName() {
        pairs();
        assertEquals(List.of(List.of(1L, 10L), List.of(2L, 10L), List.of(1L, 20L), List.of(2L, 20L)),
                values("SELECT u.id, t.id FROM u, t ORDER BY t.id, u.id"));
        assertEquals(List.of(List.of(1L, 20L), List.of(2L, 20L), List.of(1L, 10L), List.of(2L, 10L)),
                values("SELECT u.id, t.id FROM u, t ORDER BY t.id DESC, u.id"));
        assertEquals(List.of(List.of(2L, 20L), List.of(1L, 20L), List.of(2L, 10L), List.of(1L, 10L)),
                values("SELECT u.id, t.id FROM u JOIN t ON u.id < t.id ORDER BY t.id DESC, u.id DESC"));
        assertEquals(List.of(List.of(1L, 10L), List.of(2L, 10L), List.of(1L, 20L), List.of(2L, 20L)),
                values("SELECT u.id, t.id FROM u, t ORDER BY t.id + 0, u.id"));
        assertEquals(List.of(List.of(1L, 10L), List.of(2L, 10L), List.of(1L, 20L), List.of(2L, 20L)),
                values("SELECT DISTINCT u.id, t.id FROM u, t ORDER BY t.id, u.id"));
    }

    @Test
    void testAQualifiedKeyBesideABareKey() {
        pairs();
        assertEquals(List.of(List.of(1L, 20L, "t2"), List.of(2L, 20L, "t2"), List.of(1L, 10L, "t1"),
                List.of(2L, 10L, "t1")), values("SELECT u.id, t.id, t.name FROM u, t ORDER BY t.id DESC, name, u.id"));
    }

    @Test
    void testAQualifiedKeyReadsItsAliasedColumn() {
        pairs();
        // Before the fix, t.id bound to the output id, which is u's.
        assertEquals(List.of(List.of(10L, 1L), List.of(10L, 2L), List.of(20L, 1L), List.of(20L, 2L)),
                values("SELECT t.id AS x, u.id FROM u, t ORDER BY t.id, u.id"));
        assertEquals(List.of(List.of(2L, 10L, 1L), List.of(1L, 10L, 1L), List.of(2L, 20L, 1L), List.of(1L, 20L, 1L)),
                values("SELECT u.id, t.id, COUNT(*) AS n FROM u, t GROUP BY u.id, t.id ORDER BY t.id, u.id DESC"));
    }

    /**
     * Strings compare by code point: a VALUES query, a table and a CSV file, each in
     * memory and with every sort and aggregate spilled.
     */
    @Nested
    class StringsCompareByCodePoint {

        @TempDir
        Path directory;

        @ParameterizedTest
        @CsvSource({"values, " + EngineOptions.THRESHOLD, "table, " + EngineOptions.THRESHOLD,
                "csv, " + EngineOptions.THRESHOLD, "values, 1", "table, 1", "csv, 1"})
        void testORDERBYMINMAXAndOverASource(final String source, final long threshold) throws IOException {
            Files.writeString(directory.resolve("s.csv"), "k\n\uff71\n\uD834\uDD1E\na\n");
            final var options = EngineOptions.builder().external(true).threshold(threshold)
                    .directory(directory.resolve("spill")).build();
            try (var fixture = ok(SQLEngine.open(options))) {
                ok(fixture.register("r", ok(Table.rows("r", List.of(row("k", "\uff71"), row("k", "\uD834\uDD1E"),
                        row("k", "a"))))));
                final var from = switch (source) {
                    case "values" -> "(SELECT '\uff71' AS k UNION ALL SELECT '\uD834\uDD1E' UNION ALL SELECT 'a')";
                    case "table" -> "r";
                    default -> "'" + directory.resolve("s.csv") + "'";
                };
                assertEquals(List.of(List.of("a"), List.of("\uff71"), List.of("\uD834\uDD1E")),
                        JoinTests.values(fixture, "SELECT k FROM " + from + " s ORDER BY k"));
                assertEquals(List.of(List.of("\uD834\uDD1E"), List.of("\uff71"), List.of("a")),
                        JoinTests.values(fixture, "SELECT k FROM " + from + " s ORDER BY k DESC"));
                assertEquals(List.of(List.of("a", "\uD834\uDD1E")),
                        JoinTests.values(fixture, "SELECT MIN(k), MAX(k) FROM " + from + " s"));
                assertEquals(List.of(List.of("\uD834\uDD1E")),
                        JoinTests.values(fixture, "SELECT k FROM " + from + " s WHERE k > '\uff71'"));
                assertEquals(List.of(List.of("a")), JoinTests.values(fixture,
                        "SELECT a.k FROM " + from + " a JOIN " + from + " b ON a.k < b.k WHERE b.k = '\uff71'"));
            }
        }
    }

    /**
     * An alias inside an ORDER BY expression.
     */
    @Nested
    class AliasInsideAnExpression {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void testTheInputColumnWinsOverASELECTAliasOfTheSameName() {
            assertEquals(List.of(List.of(30L, "Alice"), List.of(9L, "Bob"), List.of(100L, "Carol"),
                    Arrays.asList(null, null), List.of(29L, "Eve")),
                    JoinTests.values(fixture, "SELECT age AS id, name FROM t ORDER BY id + 0"));
            assertEquals(List.of(List.of("Bob"), List.of("Eve"), List.of("Alice"), List.of("Carol"),
                    Collections.singletonList((Object) null)),
                    JoinTests.values(fixture, "SELECT name AS age FROM t ORDER BY age + 0"));
        }

        @Test
        void testABareKeyOrAnAliasNoInputColumnShadowsIsTheOutput() {
            final var ages = List.of(List.of(9L), List.of(29L), List.of(30L), List.of(100L),
                    Collections.singletonList((Object) null));
            assertEquals(ages, JoinTests.values(fixture, "SELECT age AS id FROM t ORDER BY id"));
            assertEquals(ages, JoinTests.values(fixture, "SELECT age AS a FROM t ORDER BY a + 0"));
        }
    }

    /**
     * One order for -0.0 and NaN, on the correctness fixture spilling past 1 KiB; the spilled sort's test is in
     * {@link SortSpillTests}.
     */
    @Nested
    class OneOrderForNegativeZeroAndNaN {

        static final String NAN = "CAST('NaN' AS DOUBLE)";

        static final String V = "(SELECT CAST('0.0' AS DOUBLE) AS y, 1 AS i "
                + "UNION ALL SELECT CAST('-0.0' AS DOUBLE), 2 UNION ALL SELECT CAST('0.0' AS DOUBLE), 3) v";

        @TempDir
        Path directory;

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.builder().threshold(1024).directory(directory).build());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        @Test
        void test00And00TieInORDERBY() {
            final var expected = List.of(List.of(1L), List.of(2L), List.of(3L));
            assertEquals(expected, JoinTests.values(fixture, "SELECT i FROM " + V + " ORDER BY y, i"));
            assertEquals(expected, JoinTests.values(fixture, "SELECT i FROM " + V + " ORDER BY y"));
        }

        @Test
        void testNaNEqualsNaNAndIsAboveEveryOtherNumber() {
            assertEquals(List.of(List.of(true, true, false, false)), JoinTests.values(fixture, "SELECT " + NAN + " = "
                    + NAN + ", " + NAN + " > 1e308, " + NAN + " <> " + NAN + ", " + NAN + " < 0.0"));
            assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(4L), List.of(10L)),
                    JoinTests.values(fixture, "SELECT id FROM t WHERE " + NAN + " * id = " + NAN + " ORDER BY id"));
        }

        @Test
        void testNaNSortsLastAscendingAndIsTheMAX() {
            final var w = "(SELECT " + NAN + " AS y, 1 AS i UNION ALL SELECT 1.0, 2 UNION ALL SELECT -1.0, 3) w";
            assertEquals(List.of(List.of(3L), List.of(2L), List.of(1L)),
                    JoinTests.values(fixture, "SELECT i FROM " + w + " ORDER BY y"));
            assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L)),
                    JoinTests.values(fixture, "SELECT i FROM " + w + " ORDER BY y DESC"));
            final var row = JoinTests.values(fixture, "SELECT MIN(y), MAX(y) FROM " + w).getFirst();
            assertEquals(-1.0, row.getFirst());
            assertTrue(Double.isNaN((Double) row.getLast()));
        }
    }
}
