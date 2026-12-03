package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.dataframe.DataFrame.Aggregate;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.dataset.DatasetReader;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergCatalog;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergReader;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.physical.PhysicalFileScan;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Each DataFrame operation gives the same column names, types and rows as the equivalent SQL query over the same
 * data. The rows are compared in order where the query defines one, as a sorted multiset otherwise.
 */
class ParityTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    /**
     * {@code p}: people, with a spaced column name and NULLs in {@code dept}, {@code salary} and {@code age}; rows 2
     * and 6 share {@code name} and {@code dept}.
     */
    private static final Table PEOPLE = ok(Table.rows("p", List.of(
            row("id", 1L, "name", "Alice", "First Name", "Alice", "dept", "eng", "salary", 100.0, "age", 30L),
            row("id", 2L, "name", "Bob", "First Name", "Bob", "dept", "eng", "salary", 80.0, "age", null),
            row("id", 3L, "name", "Carol", "First Name", "Carol", "dept", "ops", "salary", null, "age", 41L),
            row("id", 4L, "name", "Dan", "First Name", "Dan", "dept", null, "salary", 60.0, "age", 25L),
            row("id", 5L, "name", "Eve", "First Name", "Eve", "dept", "ops", "salary", 90.0, "age", 35L),
            row("id", 6L, "name", "Bob", "First Name", "Bob", "dept", "eng", "salary", 85.0, "age", 28L)),
            new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING),
                    Field.of("First Name", DataType.STRING), Field.of("dept", DataType.STRING),
                    Field.of("salary", DataType.FLOAT64), Field.of("age", DataType.INT64)))));

    /**
     * {@code d}: departments. {@code dept} is the join key; {@code name} collides with {@code p.name}; {@code hr} has
     * no people and {@code p} has a person with no department.
     */
    private static final Table DEPTS = ok(Table.rows("d", List.of(
            row("dept", "eng", "floor", 3L, "name", "Engineering"),
            row("dept", "ops", "floor", 1L, "name", "Operations"),
            row("dept", "hr", "floor", 2L, "name", "People")),
            new Schema(List.of(Field.of("dept", DataType.STRING), Field.of("floor", DataType.INT64),
                    Field.of("name", DataType.STRING)))));

    /**
     * {@code f}: floors, a third side that also has {@code name}.
     */
    private static final Table FLOORS = ok(Table.rows("f", List.of(
            row("dept", "eng", "name", "Third"),
            row("dept", "ops", "name", "First")),
            new Schema(List.of(Field.of("dept", DataType.STRING), Field.of("name", DataType.STRING)))));

    /**
     * {@code e}: events, for typing a literal against a timestamp column.
     */
    private static final Table EVENTS = ok(Table.rows("e", List.of(
            row("id", 1L, "seen", Instant.parse("2024-05-01T00:00:00Z")),
            row("id", 2L, "seen", Instant.parse("2024-07-01T00:00:00Z")),
            row("id", 3L, "seen", null)),
            new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("seen", DataType.TIMESTAMP)))));

    private final DataFrame p = DataFrame.of(PEOPLE);
    private final DataFrame d = DataFrame.of(DEPTS);
    private SQLEngine engine;

    /**
     * The rows of {@code table} as text, one line per row, cells joined by {@code " | "}, read by position.
     */
    private static List<String> lines(final Table table) {
        final var lines = new ArrayList<String>(table.size());
        for (var row = 0; row < table.size(); row++) {
            final var cells = new ArrayList<String>();
            for (final var column : table.columns()) {
                cells.add(String.valueOf(column.value(row)));
            }
            lines.add(String.join(" | ", cells));
        }
        return lines;
    }

    /**
     * Expect {@code actual} and {@code expected} to hold the same names, types and rows, in order when asked.
     */
    private static void match(final Table actual, final Table expected, final boolean ordered) {
        assertEquals(expected.schema().names(), actual.schema().names(), "column names");
        assertEquals(expected.schema().fields().stream().map(Field::type).toList(),
                actual.schema().fields().stream().map(Field::type).toList(), "column types");
        final var have = new ArrayList<>(lines(actual));
        final var want = new ArrayList<>(lines(expected));
        if (!ordered) {
            have.sort(null);
            want.sort(null);
        }
        assertEquals(want, have, ordered ? "rows in order" : "rows");
    }

    /**
     * The names and types of {@code schema}, {@code name: type} joined by commas.
     */
    private static String shape(final Schema schema) {
        return String.join(", ", schema.fields().stream().map(field -> field.name() + ": " + field.type()).toList());
    }

    /**
     * Expect each frame's derived schema to be its result's.
     */
    private static void shapes(final List<DataFrame> frames) {
        for (final var frame : frames) {
            final var result = ok(frame.execute());
            assertEquals(shape(result.schema()), shape(frame.schema().orElseThrow()));
        }
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
        ok(engine.register("p", PEOPLE));
        ok(engine.register("d", DEPTS));
        ok(engine.register("f", FLOORS));
        ok(engine.register("e", EVENTS));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * Run {@code frame} and {@code sql} and expect the same names, types and rows, in order when {@code ordered}.
     */
    private void same(final DataFrame frame, final String sql, final boolean ordered) {
        match(ok(frame.execute()), ok(engine.execute(sql)), ordered);
    }

    private void same(final DataFrame frame, final String sql) {
        same(frame, sql, false);
    }

    @Nested
    class ParitySelectFilterLimitOrderByDropRenameWithColumnDistinct {

        @Test
        void testSelectPicksColumnsInTheOrderGiven() {
            same(p.select(List.of("salary", "id")), "SELECT salary, id FROM p");
        }

        @Test
        void testSelectTakesASpacedNameAsWritten() {
            same(p.select(List.of("First Name", "id")), "SELECT \"First Name\", id FROM p");
        }

        @Test
        void testFilterOnANumericComparison() {
            same(p.filter("age > 28"), "SELECT * FROM p WHERE age > 28");
        }

        @Test
        void testFilterOnASingleQuotedStringLiteral() {
            same(p.filter("dept = 'eng'"), "SELECT * FROM p WHERE dept = 'eng'");
        }

        @Test
        void testFilterDropsRowsWhereThePredicateIsNULL() {
            same(p.filter("salary >= 80"), "SELECT * FROM p WHERE salary >= 80");
        }

        @Test
        void testLimitKeepsTheFirstRows() {
            same(p.limit(3), "SELECT * FROM p LIMIT 3", true);
        }

        @Test
        void testLimitWithAnOffsetAfterAnOrder() {
            same(p.orderBy("id", true).limit(2, 1), "SELECT * FROM p ORDER BY id LIMIT 2 OFFSET 1", true);
        }

        @Test
        void testLimitPastTheEndReturnsWhatRemains() {
            same(p.orderBy("id", true).limit(10, 4), "SELECT * FROM p ORDER BY id LIMIT 10 OFFSET 4", true);
        }

        @Test
        void testOrderByAscendingPutsNULLsLast() {
            same(p.orderBy("age", true), "SELECT * FROM p ORDER BY age", true);
        }

        @Test
        void testOrderByDescendingPutsNULLsLast() {
            same(p.orderBy("age", false), "SELECT * FROM p ORDER BY age DESC", true);
        }

        @Test
        void testOrderByAscendingOnADoubleColumnPutsNULLsLast() {
            same(p.orderBy("salary", true), "SELECT * FROM p ORDER BY salary NULLS LAST", true);
        }

        @Test
        void testOrderByOnASpacedName() {
            same(p.orderBy("First Name", false).select(List.of("First Name")),
                    "SELECT \"First Name\" FROM p ORDER BY \"First Name\" DESC", true);
        }

        @Test
        void testDropRemovesTheNamedColumns() {
            same(p.drop(List.of("salary", "First Name")), "SELECT id, name, dept, age FROM p");
        }

        @Test
        void testDropRejectsAnUnknownName() {
            failsWith(p.drop(List.of("missing", "age")).execute(), Kind.INVALID, "Unknown column: missing");
        }

        @Test
        void testRenameRenamesInPlace() {
            final Map<String, String> renames = new LinkedHashMap<>();
            renames.put("age", "years");
            renames.put("First Name", "forename");
            same(p.rename(renames),
                    "SELECT id, name, \"First Name\" AS forename, dept, salary, age AS years FROM p");
        }

        @Test
        void testRenameRejectsAnUnknownName() {
            failsWith(p.rename(Map.of("missing", "x")).execute(), Kind.INVALID, "Unknown column: missing");
        }

        @Test
        void testWithColumnAppendsANewColumn() {
            same(p.withColumn("bonus", "salary * 2"),
                    "SELECT id, name, \"First Name\", dept, salary, age, salary * 2 AS bonus FROM p");
        }

        @Test
        void testWithColumnReplacesAColumnInPlace() {
            same(p.withColumn("age", "age + 1"),
                    "SELECT id, name, \"First Name\", dept, salary, age + 1 AS age FROM p");
        }

        @Test
        void testWithColumnThenSelectSeesTheNewColumn() {
            same(p.withColumn("twice", "id * 2").select(List.of("twice")), "SELECT id * 2 AS twice FROM p");
        }

        @Test
        void testDistinctRemovesDuplicateRows() {
            same(p.select(List.of("name", "dept")).distinct(), "SELECT DISTINCT name, dept FROM p");
        }

        @Test
        void testDistinctKeepsOneNULL() {
            same(p.select(List.of("dept")).distinct(), "SELECT DISTINCT dept FROM p");
        }
    }

    @Nested
    class ParityExpressions {

        @Test
        void testANonBooleanFilterIsInvalidOnBothAPIs() {
            failsWith(p.filter("age").execute(), Kind.INVALID);
            failsWith(engine.execute("SELECT id FROM p WHERE age"), Kind.INVALID);
            failsWith(engine.execute("SELECT id FROM p WHERE 1"), Kind.INVALID);
        }

        @Test
        void testFilterOnAQuotedSpacedName() {
            same(p.filter("\"First Name\" = 'Alice'"), "SELECT * FROM p WHERE \"First Name\" = 'Alice'");
        }

        @Test
        void testFilterAcceptsEqualsEqualsAsEquals() {
            same(p.filter("\"First Name\" == 'Bob'"), "SELECT * FROM p WHERE \"First Name\" = 'Bob'");
        }

        @Test
        void testSQLAcceptsEqualsEqualsAsEquals() {
            match(ok(engine.execute("SELECT id FROM p WHERE dept == 'ops'")),
                    ok(engine.execute("SELECT id FROM p WHERE dept = 'ops'")), false);
        }

        @Test
        void testFilterReadsADoubleQuotedNameAsAnIdentifier() {
            same(p.filter("\"dept\" = 'eng'"), "SELECT * FROM p WHERE dept = 'eng'");
        }

        @Test
        void testFilterWithParenthesesISNULLAndIN() {
            final var predicate = "(age > 30 OR age IS NULL) AND dept IN ('eng', 'ops')";
            same(p.filter(predicate), "SELECT * FROM p WHERE " + predicate);
        }

        @Test
        void testFilterWithLIKEAndNOT() {
            final var predicate = "name LIKE '%o%' AND NOT salary > 82";
            same(p.filter(predicate), "SELECT * FROM p WHERE " + predicate);
        }

        @Test
        void testFilterWithISNOTNULL() {
            same(p.filter("salary IS NOT NULL"), "SELECT * FROM p WHERE salary IS NOT NULL");
        }

        @Test
        void testFilterComparesTwoColumns() {
            same(p.filter("salary > age * 2"), "SELECT * FROM p WHERE salary > age * 2");
        }

        @Test
        void testFilterWithTheLiteralOnTheLeft() {
            same(p.filter("30 < age"), "SELECT * FROM p WHERE 30 < age");
        }

        @Test
        void testFilterCallsAFunction() {
            same(p.filter("UPPER(name) = 'BOB'"), "SELECT * FROM p WHERE UPPER(name) = 'BOB'");
        }

        @Test
        void testFilterReadsAStringLiteralAgainstATimestamp() {
            same(DataFrame.of(EVENTS).filter("seen > '2024-06-01'"), "SELECT * FROM e WHERE seen > '2024-06-01'");
        }

        @Test
        void testWithColumnUsesStandardArithmeticPrecedence() {
            same(p.withColumn("x", "age + 10 * 2").select(List.of("id", "x")), "SELECT id, age + 10 * 2 AS x FROM p");
        }

        @Test
        void testWithColumnWithParentheses() {
            same(p.withColumn("x", "(age + 10) * 2").select(List.of("id", "x")),
                    "SELECT id, (age + 10) * 2 AS x FROM p");
        }

        @Test
        void testWithColumnOnAQuotedSpacedName() {
            same(p.withColumn("forename", "LOWER(\"First Name\")").select(List.of("id", "forename")),
                    "SELECT id, LOWER(\"First Name\") AS forename FROM p");
        }

        @Test
        void testWithColumnWithCASE() {
            final var expression = "CASE WHEN age > 30 THEN 'senior' ELSE 'junior' END";
            same(p.withColumn("band", expression).select(List.of("id", "band")),
                    "SELECT id, " + expression + " AS band FROM p");
        }

        @Test
        void testWithColumnWithCAST() {
            same(p.withColumn("years", "CAST(age AS DOUBLE)").select(List.of("id", "years")),
                    "SELECT id, CAST(age AS DOUBLE) AS years FROM p");
        }

        @Test
        void testWithColumnAddsTwoColumns() {
            same(p.withColumn("x", "salary + age").select(List.of("id", "x")), "SELECT id, salary + age AS x FROM p");
        }

        @Test
        void testAMalformedPredicateFailsWithKindInvalid() {
            failsWith(p.filter("age >").execute(), Kind.INVALID);
        }

        @Test
        void testAMalformedExpressionFailsWithKindInvalid() {
            failsWith(p.withColumn("x", "age +").execute(), Kind.INVALID);
        }
    }

    @Nested
    class ParityAggJoinUnion {

        @Test
        void testAggWithoutGroupByCountAndSum() {
            same(p.agg(Aggregate.of("salary", "COUNT"), Aggregate.of("age", "SUM")),
                    "SELECT COUNT(salary) AS salary, SUM(age) AS age FROM p");
        }

        @Test
        void testAggWithoutGroupByAvgMinAndMax() {
            same(p.agg(Aggregate.of("salary", "AVG"), Aggregate.of("age", "MIN"), Aggregate.of("name", "MAX")),
                    "SELECT AVG(salary) AS salary, MIN(age) AS age, MAX(name) AS name FROM p");
        }

        @Test
        void testAggMeanIsAvg() {
            // `mean` is AVG.
            same(p.agg(Aggregate.of("age", "AVG")), "SELECT AVG(age) AS age FROM p");
        }

        @Test
        void testGroupByAndAggCountAndSumPerGroup() {
            same(p.groupBy(List.of("dept")).agg(Aggregate.of("id", "COUNT"), Aggregate.of("salary", "SUM")),
                    "SELECT dept, COUNT(id) AS id, SUM(salary) AS salary FROM p GROUP BY dept");
        }

        @Test
        void testGroupByAndAggAvgMinAndMaxPerGroup() {
            same(p.groupBy(List.of("dept"))
                    .agg(Aggregate.of("salary", "AVG"), Aggregate.of("age", "MIN"), Aggregate.of("id", "MAX")),
                    "SELECT dept, AVG(salary) AS salary, MIN(age) AS age, MAX(id) AS id FROM p GROUP BY dept");
        }

        @Test
        void testGroupByOnTwoKeys() {
            same(p.groupBy(List.of("dept", "name")).agg(Aggregate.of("id", "COUNT")),
                    "SELECT dept, name, COUNT(id) AS id FROM p GROUP BY dept, name");
        }

        @Test
        void testGroupByOnASpacedName() {
            same(p.groupBy(List.of("First Name")).agg(Aggregate.of("age", "MAX")),
                    "SELECT \"First Name\", MAX(age) AS age FROM p GROUP BY \"First Name\"");
        }

        @Test
        void testInnerJoinQualifiesCollidingNamesBySide() {
            same(p.join(d, "dept"), "SELECT * FROM p JOIN d USING (dept)");
        }

        @Test
        void testLeftJoinQualifiesCollidingNamesBySide() {
            same(p.join(d, "dept", DataFrame.Join.LEFT), "SELECT * FROM p LEFT JOIN d USING (dept)");
        }

        @Test
        void testRightJoinQualifiesCollidingNamesBySide() {
            same(p.join(d, "dept", DataFrame.Join.RIGHT), "SELECT * FROM p RIGHT JOIN d USING (dept)");
        }

        @Test
        void testFullJoinQualifiesCollidingNamesBySide() {
            same(p.join(d, "dept", DataFrame.Join.FULL), "SELECT * FROM p FULL JOIN d USING (dept)");
        }

        @Test
        void testANameBothSidesHaveIsNumbered() {
            final var a = ok(DataFrame.rows(List.of(row("k", 1L, "v", "a"))));
            final var b = ok(DataFrame.rows(List.of(row("k", 1L, "v", "b"))));
            final var joined = a.join(b, "k");
            final var result = ok(joined.execute());
            assertEquals(List.of("k", "v", "v_1"), result.schema().names());
            assertEquals(result.schema().names(), joined.columns().orElseThrow());
            assertEquals(List.of("1 | a | b"), lines(result));
            assertEquals(List.of("id", "name", "First Name"),
                    ok(p.join(p, "id").execute()).schema().names().subList(0, 3));
        }

        @Test
        void testCrossJoinIgnoresOn() {
            same(p.join(d, "dept", DataFrame.Join.CROSS), "SELECT * FROM p CROSS JOIN d");
        }

        @Test
        void testInnerJoinWithoutANameCollisionCoalescesTheKey() {
            same(p.join(d.drop(List.of("name")), "dept"),
                    "SELECT * FROM p JOIN (SELECT dept, floor FROM d) AS d USING (dept)");
        }

        @Test
        void testRightJoinWithoutANameCollisionKeepsTheRightKey() {
            same(p.join(d.drop(List.of("name")), "dept", DataFrame.Join.RIGHT),
                    "SELECT * FROM p RIGHT JOIN (SELECT dept, floor FROM d) AS d USING (dept)");
        }

        @Test
        void testFullJoinWithoutANameCollisionCoalescesTheKey() {
            same(p.join(d.drop(List.of("name")), "dept", DataFrame.Join.FULL),
                    "SELECT * FROM p FULL JOIN (SELECT dept, floor FROM d) AS d USING (dept)");
        }

        @Test
        void testUnionKeepsDuplicatesUNIONALL() {
            same(p.select(List.of("dept")).union(d.select(List.of("dept"))),
                    "SELECT dept FROM p UNION ALL SELECT dept FROM d");
        }

        @Test
        void testUnionTakesTheLeftNamesAndTheCommonType() {
            same(p.select(List.of("salary")).union(d.select(List.of("floor"))),
                    "SELECT salary FROM p UNION ALL SELECT floor FROM d");
        }

        @Test
        void testUnionWithADifferentColumnCountFailsWithKindSchema() {
            failsWith(p.select(List.of("id", "name")).union(d.select(List.of("floor"))).execute(), Kind.SCHEMA);
        }

        @Test
        void testTheSchemaOfAggJoinAndUnionIsTheResults() {
            shapes(List.of(
                    p.groupBy(List.of("dept"))
                            .agg(Aggregate.of("id", "SUM"), Aggregate.of("salary", "AVG"),
                                    Aggregate.of("age", "COUNT")),
                    p.agg(Aggregate.of("age", "SUM")),
                    p.join(d, "dept", DataFrame.Join.RIGHT),
                    p.join(d, "dept", DataFrame.Join.CROSS),
                    d.select(List.of("floor")).union(p.select(List.of("salary")))));
        }

        @Test
        void testSQLUNIONWithADifferentColumnCountFailsWithKindSchema() {
            failsWith(engine.execute("SELECT id, name FROM p UNION ALL SELECT floor FROM d"), Kind.SCHEMA);
        }
    }

    /**
     * A joined frame reports a colliding column numbered, {@code name} and {@code name_1}, as SQL's {@code SELECT *}
     * does, and every name-taking operation takes those names: these compare values, and check the frame's names
     * against its own {@code columns}.
     */
    @Nested
    class ParityNumberedNames {

        private final DataFrame joined = p.join(d, "dept");

        /**
         * Run {@code frame} and {@code sql}, expect the same rows and {@code names} for the frame's result.
         */
        private void values(final DataFrame frame, final String sql, final List<String> names,
                final boolean ordered) {
            final var actual = ok(frame.execute());
            final var expected = ok(engine.execute(sql));
            assertEquals(names, actual.schema().names(), "column names");
            assertEquals(names, frame.columns().orElseThrow(), "reported columns");
            final var have = new ArrayList<>(lines(actual));
            final var want = new ArrayList<>(lines(expected));
            if (!ordered) {
                have.sort(null);
                want.sort(null);
            }
            assertEquals(want, have, "rows");
        }

        private void values(final DataFrame frame, final String sql, final List<String> names) {
            values(frame, sql, names, false);
        }

        @Test
        void testSelectTakesNumberedNamesAndKeepsThem() {
            values(joined.select(List.of("name_1", "name")), "SELECT d.name, p.name FROM p JOIN d USING (dept)",
                    List.of("name_1", "name"));
        }

        @Test
        void testSelectTakesEveryNameTheFrameReports() {
            final var all = joined.select(joined.columns().orElseThrow());
            same(all, "SELECT * FROM p JOIN d USING (dept)");
            assertEquals(joined.columns(), all.columns());
            // A selection of one numbered name.
            assertEquals(List.of("name_1"), joined.select(List.of("name_1")).columns().orElseThrow());
        }

        @Test
        void testOrderByTakesANumberedName() {
            values(joined.orderBy("name_1", false).select(List.of("name_1")),
                    "SELECT d.name FROM p JOIN d USING (dept) ORDER BY d.name DESC", List.of("name_1"), true);
        }

        @Test
        void testDropTakesANumberedNameAndKeepsTheOthers() {
            // The USING key first.
            values(joined.drop(List.of("name_1", "First Name")),
                    "SELECT dept, id, p.name, salary, age, floor FROM p JOIN d USING (dept)",
                    List.of("dept", "id", "name", "salary", "age", "floor"));
        }

        @Test
        void testRenameTakesANumberedName() {
            values(joined.rename(Map.of("name", "person")).select(List.of("person", "name_1")),
                    "SELECT p.name, d.name FROM p JOIN d USING (dept)", List.of("person", "name_1"));
        }

        @Test
        void testWithColumnKeepsTheNumberedNames() {
            values(joined.withColumn("up", "floor + 1").select(List.of("name", "up")),
                    "SELECT p.name, floor + 1 FROM p JOIN d USING (dept)", List.of("name", "up"));
        }

        @Test
        void testGroupByAndAggTakeNumberedNames() {
            values(joined.groupBy(List.of("name_1")).agg(Aggregate.of("name", "COUNT")),
                    "SELECT d.name, COUNT(p.name) FROM p JOIN d USING (dept) GROUP BY d.name",
                    List.of("name_1", "name"));
        }

        @Test
        void testAJoinAfterAJoinTakesItsKey() {
            values(joined.join(DataFrame.of(EVENTS), "id").select(List.of("id", "name_1")),
                    "SELECT id, d.name FROM p JOIN d USING (dept) JOIN e USING (id)", List.of("id", "name_1"));
        }

        @Test
        void testASideQualifiedNameIsNotAColumnOfTheJoin() {
            failsWith(joined.select(List.of("p.name")).execute(), Kind.INVALID, "p.name");
        }

        @Test
        void testAThreeWayJoinNumbersEveryRepeat() {
            final var three = joined.join(DataFrame.of(FLOORS), "dept");
            same(three, "SELECT * FROM p JOIN d USING (dept) JOIN f USING (dept)");
            assertEquals(ok(three.execute()).schema().names(), three.columns().orElseThrow());
            assertEquals(List.of("name", "name_1", "name_2"),
                    three.columns().orElseThrow().stream().filter(column -> column.startsWith("name")).toList());
            values(three.select(List.of("name_2", "name")),
                    "SELECT f.name, p.name FROM p JOIN d USING (dept) JOIN f USING (dept)",
                    List.of("name_2", "name"));
        }

        @Test
        void testTheSchemaOfTheseFramesIsTheResults() {
            shapes(List.of(
                    joined.select(List.of("name", "floor")),
                    joined.drop(List.of("name")),
                    joined.rename(Map.of("name_1", "department")),
                    joined.withColumn("up", "floor + 1"),
                    joined.groupBy(List.of("name_1")).agg(Aggregate.of("salary", "SUM")),
                    joined.join(DataFrame.of(FLOORS), "dept")));
        }
    }

    @Nested
    class ParityPipelines {

        @Test
        void testFilterSelectGroupByAndAggOrderByLimit() {
            same(p.filter("age > 20").select(List.of("dept", "salary")).groupBy(List.of("dept"))
                    .agg(Aggregate.of("salary", "SUM")).orderBy("salary", false).limit(2),
                    "SELECT * FROM (SELECT dept, SUM(salary) AS salary FROM p WHERE age > 20 GROUP BY dept) AS s "
                            + "ORDER BY salary DESC LIMIT 2",
                    true);
        }

        @Test
        void testJoinFilterSelectOrderBy() {
            same(p.join(d.drop(List.of("name")), "dept").filter("floor > 1").select(List.of("id", "floor"))
                    .orderBy("id"),
                    "SELECT id, floor FROM p JOIN (SELECT dept, floor FROM d) AS d USING (dept) WHERE floor > 1 "
                            + "ORDER BY id",
                    true);
        }

        @Test
        void testWithColumnFilterOnItOrderByDescending() {
            same(p.withColumn("total", "salary + age").filter("total > 110").select(List.of("id", "total"))
                    .orderBy("total", false),
                    "SELECT id, salary + age AS total FROM p WHERE salary + age > 110 ORDER BY total DESC", true);
        }

        @Test
        void testRenameFilterOnTheNewNameSelect() {
            same(p.rename(Map.of("age", "years")).filter("years < 35").select(List.of("id", "years")),
                    "SELECT id, age AS years FROM p WHERE age < 35");
        }

        @Test
        void testDistinctOrderByWithNULLsLimit() {
            same(p.select(List.of("dept")).distinct().orderBy("dept").limit(3),
                    "SELECT DISTINCT dept FROM p ORDER BY dept LIMIT 3", true);
        }

        @Test
        void testUnionGroupByAndAgg() {
            same(p.select(List.of("dept", "id")).union(d.select(List.of("dept", "floor"))).groupBy(List.of("dept"))
                    .agg(Aggregate.of("id", "COUNT")),
                    "SELECT dept, COUNT(id) AS id FROM (SELECT dept, id FROM p UNION ALL SELECT dept, floor FROM d) "
                            + "AS u GROUP BY dept");
        }

        @Test
        void testAQuotedFilterWithColumnWithPrecedenceOrderBy() {
            same(p.filter("\"First Name\" <> 'Dan'").withColumn("x", "age + 10 * 2").select(List.of("id", "x"))
                    .orderBy("x"),
                    "SELECT id, age + 10 * 2 AS x FROM p WHERE \"First Name\" <> 'Dan' ORDER BY x", true);
        }
    }

    /**
     * SQL has no sample, so these pin the exact seeded rows of the reference answers.
     */
    @Nested
    class ParitySample {

        private static List<Object> ids(final Table table) {
            final var column = table.column("id").value().orElseThrow();
            final var out = new ArrayList<Object>(table.size());
            for (var row = 0; row < table.size(); row++) {
                out.add(column.value(row));
            }
            return out;
        }

        @Test
        void testASeededSampleKeepsRoundNFractionPinnedRows() {
            assertEquals(List.of(5L, 4L, 1L), ids(ok(p.sample(0.5, 7L).execute())));
        }

        @Test
        void testTheSameSeedGivesTheSameRows() {
            final var first = ok(p.sample(0.5, 11L).execute());
            final var second = ok(p.sample(0.5, 11L).execute());
            assertEquals(lines(first), lines(second));
        }

        @Test
        void testASampleKeepsTheInputColumnsAndTypes() {
            match(ok(p.sample(1.0, 3L).execute()), ok(engine.execute("SELECT * FROM p")), false);
        }

        @Test
        void testASampleOfZeroIsEmptyWithTheInputSchema() {
            match(ok(p.sample(0.0, 3L).execute()), ok(engine.execute("SELECT * FROM p WHERE id < 0")), false);
        }

        @Test
        void testASampleAfterAFilterSamplesTheFilteredRows() {
            final var sample = ok(p.filter("salary > 50").sample(0.4, 3L).execute());
            assertEquals(List.of(2L, 6L), ids(sample));
            final var filtered = lines(ok(engine.execute("SELECT * FROM p WHERE salary > 50")));
            assertTrue(filtered.containsAll(lines(sample)));
        }

        @Test
        void testASelectAfterASample() {
            assertEquals(List.of("Eve", "Dan", "Alice"),
                    lines(ok(p.sample(0.5, 7L).select(List.of("name")).execute())));
        }

        @Test
        void testAFractionOutside01FailsWithKindInvalid() {
            failsWith(p.sample(1.5).execute(), Kind.INVALID);
        }
    }

    /**
     * Parity over file-backed frames, over CSV files: each case runs on both lazy roots, a {@code read} and a
     * {@code scan} over the file's schema. The two cases that count pruned row groups are in
     * {@link ParityFileBackedOverParquet}. A CSV scan selects columns but
     * leaves rows to the plan's exact filter, so the cases that guard against a filter pruned too far check the rows
     * here, and are run again over Parquet, whose row-group pruning they guard.
     */
    @Nested
    class ParityFileBacked {

        private final LocalStorage local = new LocalStorage();
        @TempDir
        Path directory;
        private SQLEngine files;
        private String left;
        private String right;
        private String wide;

        @BeforeEach
        void setup() {
            files = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
            left = directory.resolve("p.csv").toString();
            right = directory.resolve("d.csv").toString();
            wide = directory.resolve("wide.csv").toString();
            ok(DataFrame.of(PEOPLE).write(Location.file(left), CSVOptions.defaults()));
            ok(DataFrame.of(DEPTS).write(Location.file(right), CSVOptions.defaults()));
            ok(DataFrame.of(ParityReaders.wide(0, 1000)).write(Location.file(wide), CSVOptions.defaults()));
        }

        @AfterEach
        void teardown() {
            files.close();
        }

        /**
         * The lazy frame over {@code path} from {@code root}: {@code read}, or {@code scan} over its schema.
         */
        private DataFrame open(final String root, final String path) {
            final var read = ok(DataFrame.read(Location.file(path), CSVOptions.defaults()));
            return "read".equals(root) ? read : DataFrame.scan(local, Location.file(path), read.schema().orElseThrow());
        }

        private void same(final DataFrame frame, final String sql, final boolean ordered) {
            match(ok(frame.execute()), ok(files.execute(sql)), ordered);
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testSelect(final String root) {
            same(open(root, left).select(List.of("name", "age")), "SELECT name, age FROM '" + left + "'", false);
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testFilter(final String root) {
            same(open(root, left).filter("age >= 30"), "SELECT * FROM '" + left + "' WHERE age >= 30", false);
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testFilterOnAQuotedSpacedName(final String root) {
            same(open(root, left).filter("\"First Name\" = 'Eve'"),
                    "SELECT * FROM '" + left + "' WHERE \"First Name\" = 'Eve'", false);
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testOrderByPutsNULLsLast(final String root) {
            same(open(root, left).orderBy("salary"), "SELECT * FROM '" + left + "' ORDER BY salary", true);
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testOrderByDescendingAndLimit(final String root) {
            same(open(root, wide).orderBy("value", false).limit(5),
                    "SELECT * FROM '" + wide + "' ORDER BY value DESC LIMIT 5", true);
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testGroupByAndAgg(final String root) {
            same(open(root, wide).groupBy(List.of("group"))
                    .agg(Aggregate.of("value", "SUM"), Aggregate.of("id", "COUNT")),
                    "SELECT \"group\", SUM(value) AS value, COUNT(id) AS id FROM '" + wide + "' GROUP BY \"group\"",
                    false);
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testJoinTwoFiles(final String root) {
            same(open(root, left).join(open(root, right).drop(List.of("name")), "dept"),
                    "SELECT * FROM '" + left + "' AS p JOIN (SELECT dept, floor FROM '" + right
                            + "') AS d USING (dept)",
                    false);
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testWithColumnWithPrecedence(final String root) {
            same(open(root, left).withColumn("x", "age + 10 * 2").select(List.of("id", "x")),
                    "SELECT id, age + 10 * 2 AS x FROM '" + left + "'", false);
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testFilterSelectGroupByAndAggOrderByLimit(final String root) {
            same(open(root, wide).filter("id >= 300").select(List.of("group", "value")).groupBy(List.of("group"))
                    .agg(Aggregate.of("value", "MAX")).orderBy("value").limit(3),
                    "SELECT * FROM (SELECT \"group\", MAX(value) AS value FROM '" + wide
                            + "' WHERE id >= 300 GROUP BY \"group\") AS s ORDER BY value LIMIT 3",
                    true);
        }

        // 'filter and select prune as SQL does' counts Parquet row groups: in ParityFileBackedOverParquet.

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterAfterALimitSeesOnlyTheLimitedRows(final String root) {
            assertEquals(0L, ok(open(root, wide).limit(100).filter("id >= 900").count()));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterAfterASampleSeesEverySampledRow(final String root) {
            // Pushing `id >= 900` below the sample would sample only the last rows, so the sample would differ.
            final var table = ok(open(root, wide).execute());
            assertEquals(ParitySample.ids(ok(DataFrame.of(table).sample(0.1, 5L).filter("id >= 900").execute())),
                    ParitySample.ids(ok(open(root, wide).sample(0.1, 5L).filter("id >= 900").execute())));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterOnAComputedColumnDoesNotPrune(final String root) {
            assertEquals(1000L, ok(open(root, wide).withColumn("id", "id + 900").filter("id >= 900").count()));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testASelectAfterDistinctKeepsEveryColumn(final String root) {
            assertEquals(1000L, ok(open(root, wide).distinct().select(List.of("group")).count()));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterOnAnAggregatedColumnDoesNotPruneTheRawOne(final String root) {
            // Each group's least id is below 7; pushing `id >= 900` to the file's id would leave ids from 900.
            assertEquals(0L,
                    ok(open(root, wide).groupBy(List.of("group")).agg(Aggregate.of("id", "MIN")).filter("id >= 900")
                            .count()));
        }

        // 'a filter on a group key prunes as SQL does' counts Parquet row groups: in ParityFileBackedOverParquet.

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterOverAUnionDoesNotPruneABranch(final String root) {
            // The right branch's `value` position holds its id, so pushing the filter to its own `value` would drop
            // ids from 450 to 899.
            final var union = open(root, wide).withColumn("a", "id + 0").select(List.of("a", "value"))
                    .union(open(root, wide).select(List.of("value", "id")));
            assertEquals(650L, ok(union.filter("value >= 450").count()));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterDoesNotPruneAJoinSideOnAColumnItDrops(final String root) {
            // `value` is the left side's id * 2; the right side's own `value` (at most 499.5) is dropped, so it must
            // not be pushed to that side.
            final var joined = open(root, wide).withColumn("value", "id * 2")
                    .join(open(root, wide).drop(List.of("value")), "id");
            assertEquals(100L, ok(joined.filter("value >= 1800").count()));
        }
    }

    /**
     * Parity over file-backed frames over a Parquet file of 1000 rows in 10 row groups, {@code id} ascending, so
     * {@code id >= 900} prunes 9: the two cases that count the row groups pruned and the columns read, and the six
     * cases that guard against a filter pruned too far, run again where a pushed filter prunes row groups. Each case
     * runs on both lazy roots, as in {@link ParityFileBacked}. The counters are read as deltas.
     */
    @Nested
    class ParityFileBackedOverParquet {

        private final LocalStorage local = new LocalStorage();
        @TempDir
        Path directory;
        private SQLEngine files;
        private String wide;

        @BeforeEach
        void setup() {
            files = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
            wide = directory.resolve("wide.parquet").toString();
            ok(DataFrame.of(ParityReaders.wide(0, 1000)).write(Location.file(wide),
                    ParquetOptions.builder().rows(100).build()));
        }

        @AfterEach
        void teardown() {
            files.close();
        }

        /**
         * The lazy frame over the file from {@code root}: {@code read}, or {@code scan} over its schema.
         */
        private DataFrame open(final String root) {
            final var read = ok(DataFrame.read(Location.file(wide), ParquetOptions.defaults()));
            return "read".equals(root) ? read : DataFrame.scan(local, Location.file(wide), read.schema().orElseThrow());
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testFilterAndSelectPruneAsSQLDoes(final String root) {
            final var before = Counters.current().pruned.get();
            final var columns = Counters.current().columns.get();
            final var expected = ok(files.execute("SELECT id FROM '" + wide + "' WHERE id >= 900"));
            final var pruned = Counters.current().pruned.get() - before;
            final var read = Counters.current().columns.get() - columns;
            assertEquals(9, pruned, "SQL prunes 9 of 10 row groups");
            final var start = Counters.current().pruned.get();
            final var middle = Counters.current().columns.get();
            final var actual = ok(open(root).filter("id >= 900").select(List.of("id")).execute());
            match(actual, expected, false);
            assertEquals(pruned, Counters.current().pruned.get() - start, "row groups");
            assertEquals(read, Counters.current().columns.get() - middle, "columns read");
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterAfterALimitSeesOnlyTheLimitedRows(final String root) {
            assertEquals(0L, ok(open(root).limit(100).filter("id >= 900").count()));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterAfterASampleSeesEverySampledRow(final String root) {
            // Pruning `id >= 900` below the sample would sample only the last row group, so the sample would hold
            // different rows.
            final var table = ok(open(root).execute());
            assertEquals(ParitySample.ids(ok(DataFrame.of(table).sample(0.1, 5L).filter("id >= 900").execute())),
                    ParitySample.ids(ok(open(root).sample(0.1, 5L).filter("id >= 900").execute())));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterOnAComputedColumnDoesNotPrune(final String root) {
            assertEquals(1000L, ok(open(root).withColumn("id", "id + 900").filter("id >= 900").count()));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterOnAnAggregatedColumnDoesNotPruneTheRawOne(final String root) {
            // Each group's least id is below 7; pruning `id >= 900` on the file's id would leave only ids from 900.
            assertEquals(0L, ok(open(root).groupBy(List.of("group")).agg(Aggregate.of("id", "MIN"))
                    .filter("id >= 900").count()));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterOnAGroupKeyPrunesAsSQLDoes(final String root) {
            final var before = Counters.current().pruned.get();
            final var expected = ok(files.execute("SELECT id, SUM(value) AS value FROM '" + wide
                    + "' GROUP BY id HAVING id >= 900"));
            final var pruned = Counters.current().pruned.get() - before;
            assertEquals(9, pruned, "SQL prunes 9 of 10 row groups");
            final var start = Counters.current().pruned.get();
            final var actual = ok(open(root).groupBy(List.of("id")).agg(Aggregate.of("value", "SUM"))
                    .filter("id >= 900").execute());
            match(actual, expected, false);
            assertEquals(pruned, Counters.current().pruned.get() - start, "row groups");
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterOverAUnionDoesNotPruneABranch(final String root) {
            // The right branch's `value` position holds its id, so pruning it on its own `value` would drop ids from
            // 450 to 899.
            final var union = open(root).withColumn("a", "id + 0").select(List.of("a", "value"))
                    .union(open(root).select(List.of("value", "id")));
            assertEquals(650L, ok(union.filter("value >= 450").count()));
        }

        @ParameterizedTest
        @ValueSource(strings = {"read", "scan"})
        void testAFilterDoesNotPruneAJoinSideOnAColumnItDrops(final String root) {
            // `value` is the left side's id * 2; the right side's own `value` (at most 499.5) is dropped, so it must
            // not prune that side.
            final var joined = open(root).withColumn("value", "id * 2").join(open(root).drop(List.of("value")), "id");
            assertEquals(100L, ok(joined.filter("value >= 1800").count()));
        }
    }

    /**
     * Parity over each reader: the CSV, JSON, Parquet, Arrow, Delta, Iceberg and dataset cases; the byte-cap case
     * reads a wide CSV file.
     */
    @Nested
    class ParityReaders {

        private final LocalStorage local = new LocalStorage();
        @TempDir
        Path directory;
        private SQLEngine files;

        /**
         * {@code count} rows from {@code from}, {@code id} ascending.
         */
        private static Table wide(final int from, final int count) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = from; i < from + count; i++) {
                rows.add(row("id", (long) i, "group", "g" + i % 7, "value", i * 0.5));
            }
            return ok(Table.rows("wide", rows, new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("group", DataType.STRING), Field.of("value", DataType.FLOAT64)))));
        }

        private Location at(final String name) {
            return Location.file(directory.resolve(name).toString());
        }

        private String path(final String name) {
            return directory.resolve(name).toString();
        }

        @BeforeEach
        void setup() throws IOException {
            files = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
            final var frame = DataFrame.of(PEOPLE);
            ok(frame.write(at("p.csv"), CSVOptions.defaults()));
            Files.writeString(directory.resolve("semi.csv"), "1;Alice;30\n2;Bob;\n3;\"Carol;C\";41\n");
            ok(frame.write(at("p.json"), JSONOptions.defaults()));
            ok(frame.write(at("p.jsonl"), JSONOptions.ndjson()));
            ok(DataFrame.of(wide(0, 1000)).write(at("wide.csv"), CSVOptions.defaults()));
            ok(frame.write(at("p.parquet"), ParquetOptions.defaults()));
            ok(frame.write(at("p.arrow"), ArrowOptions.defaults()));
            ok(DataFrame.of(wide(0, 1000)).write(at("wide.parquet"), ParquetOptions.builder().rows(100).build()));
        }

        @AfterEach
        void teardown() {
            files.close();
        }

        /**
         * Expect the lazy {@code read} to root its plan at a file scan and to give the {@code eager} reader's result,
         * and SQL's for {@code sql} when given.
         */
        private DataFrame agree(final Result<DataFrame, ErrorDetails> read, final Table eager, final String sql) {
            final var frame = ok(read);
            assertInstanceOf(PhysicalFileScan.class, ok(frame.plan()), "lazy");
            final var actual = ok(frame.execute());
            match(actual, eager, true);
            if (sql != null) {
                match(actual, ok(files.execute(sql)), true);
            }
            return frame;
        }

        @Test
        void testReadCsv() {
            agree(DataFrame.read(at("p.csv"), CSVOptions.defaults()),
                    ok(new CSVReader(CSVOptions.defaults()).read(local, at("p.csv"), ScanOptions.defaults())),
                    "SELECT * FROM '" + path("p.csv") + "'");
        }

        @Test
        void testReadCsvWithAndNoHeader() {
            final var options = CSVOptions.builder().delimiter(";").header(false).build();
            final var frame = agree(DataFrame.read(at("semi.csv"), options),
                    ok(new CSVReader(options).read(local, at("semi.csv"), ScanOptions.defaults())), null);
            assertEquals(3, ok(frame.execute()).size());
        }

        @Test
        void testReadCsvWithFilterColumnsAndLimit() {
            final var filter = RowFilter.compare("age", FilterOp.GE, 30L);
            final var scan = ScanOptions.builder().filter(filter).projection(List.of("age", "name")).limit(2).build();
            agree(DataFrame.read(local, at("p.csv"), CSVOptions.defaults(), scan),
                    ok(new CSVReader(CSVOptions.defaults()).read(local, at("p.csv"), scan)), null);
        }

        @Test
        void testReadCsvThenFilterAndSelect() {
            final var frame = ok(DataFrame.read(at("p.csv"), CSVOptions.defaults()));
            match(ok(frame.filter("age >= 30").select(List.of("name")).execute()),
                    ok(files.execute("SELECT name FROM '" + path("p.csv") + "' WHERE age >= 30")), true);
        }

        @Test
        void testReadJson() {
            agree(DataFrame.read(at("p.json"), JSONOptions.defaults()),
                    ok(new JSONReader(JSONOptions.defaults()).read(local, at("p.json"), ScanOptions.defaults())),
                    "SELECT * FROM '" + path("p.json") + "'");
        }

        @Test
        void testReadJsonLines() {
            agree(DataFrame.read(at("p.jsonl"), JSONOptions.ndjson()),
                    ok(new JSONReader(JSONOptions.ndjson()).read(local, at("p.jsonl"), ScanOptions.defaults())),
                    "SELECT * FROM '" + path("p.jsonl") + "'");
        }

        @Test
        void testReadJsonWithOptions() {
            final var options = JSONOptions.builder().lines(true).infer(false).build();
            agree(DataFrame.read(at("p.jsonl"), options),
                    ok(new JSONReader(options).read(local, at("p.jsonl"), ScanOptions.defaults())), null);
        }

        @Test
        void testReadParquetWithFilterAndColumns() {
            final var scan = ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.GE, 900L))
                    .projection(List.of("id", "value")).build();
            final var pruned = Counters.current().pruned.get();
            final var columns = Counters.current().columns.get();
            final var frame = agree(DataFrame.read(local, at("wide.parquet"), ParquetOptions.defaults(), scan),
                    ok(new ParquetReader(ParquetOptions.defaults()).read(local, at("wide.parquet"), scan)), null);
            // The filter prunes as a hint: the kept row group comes back whole.
            assertEquals(18, Counters.current().pruned.get() - pruned, "both reads prune 9");
            assertEquals(4, Counters.current().columns.get() - columns, "both read 2 columns");
            final var later = Counters.current().columns.get();
            assertEquals(50L, ok(frame.filter("id >= 950").select(List.of("id")).count()));
            assertEquals(1, Counters.current().columns.get() - later, "a later select narrows");
        }

        /**
         * Ten commits of 100 rows each at {@code delta}: a filter on id skips files.
         */
        private void delta() {
            final var writer = new DeltaWriter(DeltaOptions.defaults());
            for (var i = 0; i < 10; i++) {
                ok(writer.write(local, at("delta"), wide(i * 100, 100)));
            }
        }

        @Test
        void testReadDeltaAndAFilterSkipsFilesAsSQLDoes() {
            delta();
            agree(DataFrame.read(at("delta"), DeltaOptions.defaults()),
                    ok(new DeltaReader(DeltaOptions.defaults()).read(local, at("delta"), ScanOptions.defaults())),
                    "SELECT * FROM '" + path("delta") + "'");
            final var before = Counters.current().columns.get();
            final var expected = ok(files.execute("SELECT id FROM '" + path("delta") + "' WHERE id >= 900"));
            final var read = Counters.current().columns.get() - before;
            assertEquals(1, read, "SQL reads one column of one file");
            final var start = Counters.current().columns.get();
            final var frame = ok(DataFrame.read(at("delta"), DeltaOptions.defaults()));
            match(ok(frame.filter("id >= 900").select(List.of("id")).execute()), expected, true);
            assertEquals(read, Counters.current().columns.get() - start);
        }

        @Test
        void testReadDeltaAtAVersion() {
            delta();
            final var first = DeltaOptions.builder().version(1L).build();
            final var frame = agree(DataFrame.read(at("delta"), first),
                    ok(new DeltaReader(first).read(local, at("delta"), ScanOptions.defaults())), null);
            assertEquals(200, ok(frame.execute()).size());
        }

        @Test
        void testReadDeltaReadsTheVersionCurrentAtTheCall() {
            final var writer = new DeltaWriter(DeltaOptions.defaults());
            ok(writer.write(local, at("pinned_delta"), wide(0, 100)));
            final var frame = ok(DataFrame.read(at("pinned_delta"), DeltaOptions.defaults()));
            ok(writer.write(local, at("pinned_delta"), wide(100, 50)));
            assertEquals(100, ok(frame.execute()).size());
            assertEquals(100L, ok(frame.count()));
            final var fresh = ok(DataFrame.read(at("pinned_delta"), DeltaOptions.defaults()));
            assertEquals(150, ok(fresh.execute()).size());
            // An explicit version is read as given.
            final var first = ok(DataFrame.read(at("pinned_delta"), DeltaOptions.builder().version(0L).build()));
            assertEquals(100, ok(first.execute()).size());
        }

        /**
         * The partitions {@code dept=a} (ids 0 to 499) and {@code dept=b} (500 to 999) at {@code set}.
         */
        private void set() throws IOException {
            for (final var dept : List.of("a", "b")) {
                Files.createDirectories(directory.resolve("set/dept=" + dept));
                ok(DataFrame.of(wide(dept.equals("a") ? 0 : 500, 500)).write(at("set/dept=" + dept + "/part.parquet"),
                        ParquetOptions.builder().rows(100).build()));
            }
        }

        @Test
        void testReadDatasetOverPartitions() throws IOException {
            set();
            final var reader = new DatasetReader(DatasetOptions.defaults());
            agree(DataFrame.read(at("set"), DatasetOptions.defaults()),
                    ok(reader.read(local, at("set"), ScanOptions.defaults())), null);
            final var scan = ScanOptions.builder().filter(RowFilter.compare("dept", FilterOp.EQ, "b"))
                    .projection(List.of("id", "dept")).build();
            agree(DataFrame.read(local, at("set"), DatasetOptions.defaults(), scan), ok(reader.read(local, at("set"),
                    scan)), null);
        }

        // The first count is taken from the two footers, reading no column; the filtered counts are read.
        @Test
        void testReadDatasetAFilterPrunesPartitionsAndRowGroups() throws IOException {
            set();
            final var frame = ok(DataFrame.read(at("set"), DatasetOptions.defaults()));
            final var columns = Counters.current().columns.get();
            assertEquals(1000L, ok(frame.select(List.of("id")).count()));
            assertEquals(0, Counters.current().columns.get() - columns, "two footers, no column");
            final var partition = Counters.current().columns.get();
            assertEquals(500L, ok(frame.filter("dept = 'b'").select(List.of("id")).count()));
            assertEquals(5, Counters.current().columns.get() - partition, "one partition read");
            final var pruned = Counters.current().pruned.get();
            assertEquals(100L, ok(frame.filter("id >= 900").count()));
            assertEquals(9, Counters.current().pruned.get() - pruned);
        }

        @Test
        void testAGlobDatasetJoinsWithItsRepeatedNamesNumbered() throws IOException {
            set();
            final var frame = ok(DataFrame.read(Location.file(path("set/*/*.parquet")), DatasetOptions.defaults()));
            final var joined = frame.join(DataFrame.of(wide(0, 3)), "id");
            final var names = joined.columns().orElseThrow();
            assertTrue(names.containsAll(List.of("value", "value_1")), names.toString());
            final var table = ok(joined.execute());
            assertEquals(names, table.schema().names());
        }

        /**
         * Ten commits of 100 rows each at {@code iceberg}: a filter on id skips files.
         */
        private void iceberg() {
            final var writer = new IcebergWriter(IcebergOptions.defaults());
            for (var i = 0; i < 10; i++) {
                ok(writer.write(local, at("iceberg"), wide(i * 100, 100)));
            }
        }

        /**
         * The id of each snapshot of the Iceberg table {@code name}, oldest first.
         */
        @SuppressWarnings("unchecked")
        private List<Long> snapshots(final String name) {
            final var metadata = ok(IcebergCatalog.filesystem().current(local, at(name), false)).orElseThrow();
            return ((List<Map<String, Object>>) metadata.json().get("snapshots")).stream()
                    .map(snapshot -> ((Number) snapshot.get("snapshot-id")).longValue()).toList();
        }

        @Test
        void testReadIcebergAndAFilterSkipsFilesAsSQLDoes() {
            iceberg();
            agree(DataFrame.read(at("iceberg"), IcebergOptions.defaults()),
                    ok(new IcebergReader(IcebergOptions.defaults()).read(local, at("iceberg"),
                            ScanOptions.defaults())),
                    "SELECT * FROM '" + path("iceberg") + "'");
            final var before = Counters.current().columns.get();
            final var plans = Counters.current().manifests.get();
            final Table expected;
            // A fresh engine: this one holds the manifests the query above read.
            try (var fresh = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                expected = ok(fresh.execute("SELECT id FROM '" + path("iceberg") + "' WHERE id >= 900"));
            }
            final var read = Counters.current().columns.get() - before;
            final var manifests = Counters.current().manifests.get() - plans;
            assertEquals(1, read, "SQL reads one column of one file");
            final var start = Counters.current().columns.get();
            final var opened = Counters.current().manifests.get();
            final var frame = ok(DataFrame.read(at("iceberg"), IcebergOptions.defaults()));
            match(ok(frame.filter("id >= 900").select(List.of("id")).execute()), expected, true);
            assertEquals(read, Counters.current().columns.get() - start);
            assertEquals(manifests, Counters.current().manifests.get() - opened);
        }

        @Test
        void testReadIcebergAtASnapshot() {
            iceberg();
            final var first = IcebergOptions.builder().snapshot(snapshots("iceberg").getFirst()).build();
            final var frame = agree(DataFrame.read(at("iceberg"), first),
                    ok(new IcebergReader(first).read(local, at("iceberg"), ScanOptions.defaults())), null);
            assertEquals(100, ok(frame.execute()).size());
        }

        @Test
        void testReadIcebergReadsTheSnapshotCurrentAtTheCall() {
            final var writer = new IcebergWriter(IcebergOptions.defaults());
            ok(writer.write(local, at("pinned_iceberg"), wide(0, 100)));
            final var frame = ok(DataFrame.read(at("pinned_iceberg"), IcebergOptions.defaults()));
            ok(writer.write(local, at("pinned_iceberg"), wide(100, 50)));
            assertEquals(100, ok(frame.execute()).size());
            assertEquals(100L, ok(frame.count()));
            final var fresh = ok(DataFrame.read(at("pinned_iceberg"), IcebergOptions.defaults()));
            assertEquals(150, ok(fresh.execute()).size());
            final var old = ok(DataFrame.read(at("pinned_iceberg"), IcebergOptions.builder()
                    .snapshot(snapshots("pinned_iceberg").getFirst()).build()));
            assertEquals(100, ok(old.execute()).size());
        }

        @Test
        void testReadArrow() {
            agree(DataFrame.read(at("p.arrow"), ArrowOptions.defaults()),
                    ok(new ArrowReader(ArrowOptions.defaults()).read(local, at("p.arrow"), ScanOptions.defaults())),
                    "SELECT * FROM '" + path("p.arrow") + "'");
        }

        // A read of an IPC file finds the format by its magic.
        @Test
        void testReadArrowStreamOverAnIPCFile() {
            agree(DataFrame.read(at("p.arrow"), ArrowOptions.defaults()),
                    ok(new ArrowReader(ArrowOptions.defaults()).read(local, at("p.arrow"), ScanOptions.defaults())),
                    null);
        }

        @Test
        void testErrorsFoundByTheSchemaReadComeFromTheReader() throws IOException {
            delta();
            iceberg();
            set();
            final var missing = path("missing");
            failsWith(DataFrame.read(Location.file(missing), DeltaOptions.defaults()), Kind.MISSING);
            failsWith(DataFrame.read(Location.file(missing), IcebergOptions.defaults()), Kind.MISSING);
            failsWith(DataFrame.read(Location.file(missing), DatasetOptions.defaults()), Kind.MISSING);
            failsWith(DataFrame.read(at("set"), DeltaOptions.defaults()), Kind.MISSING);
            failsWith(DataFrame.read(at("set"), IcebergOptions.defaults()), Kind.MISSING);
            failsWith(DataFrame.read(local, at("set"), DatasetOptions.defaults(),
                    ScanOptions.builder().projection(List.of("x")).build()), Kind.INVALID);
            failsWith(DataFrame.read(at("delta"), DeltaOptions.builder().version(99L).build()), Kind.MISSING);
            failsWith(DataFrame.read(at("iceberg"), IcebergOptions.builder().snapshot(1L).build()), Kind.MISSING);
            failsWith(DataFrame.read(Location.file(missing + ".csv"), CSVOptions.defaults()), Kind.MISSING);
            failsWith(DataFrame.read(Location.file(missing + ".json"), JSONOptions.defaults()), Kind.MISSING);
            failsWith(DataFrame.read(Location.file(missing + ".jsonl"), JSONOptions.ndjson()), Kind.MISSING);
            failsWith(DataFrame.read(Location.file(missing + ".arrow"), ArrowOptions.defaults()), Kind.MISSING);
            failsWith(DataFrame.read(Location.file(missing + ".parquet"), ParquetOptions.defaults()), Kind.MISSING);
            failsWith(DataFrame.read(local, at("p.csv"), CSVOptions.defaults(),
                    ScanOptions.builder().projection(List.of("nope")).build()), Kind.INVALID);
            failsWith(DataFrame.read(local, at("p.parquet"), ParquetOptions.defaults(),
                    ScanOptions.builder().projection(List.of("x")).build()), Kind.INVALID);
            failsWith(DataFrame.read(at("p.csv"), ParquetOptions.defaults()), Kind.CORRUPT);
        }

        @Test
        void testAReaderCapBoundsTheResultOfTheLazyFrame() {
            final var frame = ok(DataFrame.read(local, at("p.csv"), CSVOptions.defaults(),
                    ScanOptions.builder().maxRows(3L).build()));
            failsWith(frame.execute(), Kind.LIMIT);
            failsWith(frame.rows(), Kind.LIMIT);
            assertEquals(3, ok(frame.limit(3).execute()).size());
            assertEquals(2, ok(frame.filter("id <= 2").execute()).size());
            // A terminal that streams sets no result cap, so the reader's applies only where a result is
            // materialized.
            assertEquals(6L, ok(frame.count()));
            // The tighter of the two caps applies.
            failsWith(ok(DataFrame.read(at("p.csv"), CSVOptions.defaults())).execute(
                    ScanOptions.builder().maxRows(3L).build(), EngineOptions.defaults()), Kind.LIMIT);
            // A wide file, under a byte cap.
            final var bytes = ok(DataFrame.read(local, at("wide.csv"), CSVOptions.defaults(),
                    ScanOptions.builder().maxBytes(1000L).build()));
            failsWith(bytes.execute(), Kind.LIMIT);
            // A joined frame's reader cap bounds the join's result too.
            final var joined = ok(DataFrame.read(at("p.csv"), CSVOptions.defaults()))
                    .join(frame.select(List.of("id")), "id");
            failsWith(joined.execute(), Kind.LIMIT);
        }

        @Test
        void testReadsTheScanCannotStreamAreReadWhenCalled() throws IOException {
            Files.writeString(directory.resolve("crlf.csv"), "a;b|1;2|3;4");
            final var options = CSVOptions.builder().delimiter(";").terminator("|").build();
            final var frame = ok(DataFrame.read(at("crlf.csv"), options));
            assertFalse(ok(frame.plan()) instanceof PhysicalFileScan);
            match(ok(frame.execute()), ok(new CSVReader(options).read(local, at("crlf.csv"), ScanOptions.defaults())),
                    true);
            final var json = ok(DataFrame.read(local, at("p.json"), JSONOptions.defaults(),
                    ScanOptions.builder().maxRows(null).maxBytes(null).build()));
            assertFalse(ok(json.plan()) instanceof PhysicalFileScan);
            delta();
            final var delta = ok(DataFrame.read(at("delta"), DeltaOptions.builder().concurrency(2).build()));
            assertFalse(ok(delta.plan()) instanceof PhysicalFileScan);
            match(ok(delta.execute()), ok(new DeltaReader(DeltaOptions.defaults()).read(local, at("delta"),
                    ScanOptions.defaults())), true);
        }
    }
}
