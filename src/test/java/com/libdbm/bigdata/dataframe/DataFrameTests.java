package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.physical.PhysicalLimit;
import com.libdbm.bigdata.sql.internal.physical.PhysicalTopN;
import com.libdbm.bigdata.sql.internal.spill.Session;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The frame, its execution and its single-input operations: decimal columns keeping their scale, construction,
 * {@code filter}, {@code orderBy} null placement, plan fusion, {@code withColumn}, {@code drop}, {@code rename},
 * {@code transform}, left-associative arithmetic within a precedence level, engine execution, the caps of a no-op
 * {@code execute}, decimal scale threading through a frame, and a {@code scan} frame.
 */
class DataFrameTests {

    /**
     * A row whose columns keep the order given: {@code name, value, name, value, ...}.
     */
    static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    static DataFrame people() {
        return ok(DataFrame.rows(List.of(
                row("dept", "eng", "name", "A", "salary", 100L, "age", 30L),
                row("dept", "eng", "name", "B", "salary", 120L, "age", 40L),
                row("dept", "sales", "name", "C", "salary", 80L, "age", 50L))));
    }

    private static List<String> text(final Table table, final String column) {
        return table.rows().stream().map(row -> String.valueOf(row.get(column))).toList();
    }

    @Test
    void testDropAndRenameRejectAnUnknownColumnAsSelectDoes() {
        final var frame = ok(DataFrame.rows(List.of(row("a", 1L, "b", 2L))));
        for (final var bad : List.of(frame.drop(List.of("nope")), frame.rename(Map.of("nope", "z")))) {
            failsWith(bad.execute(), Kind.INVALID, "Unknown column: nope");
        }
        assertEquals(List.of("b"), ok(frame.drop(List.of("a")).execute()).schema().names());
        assertEquals(List.of("z", "b"), ok(frame.rename(Map.of("a", "z")).execute()).schema().names());
    }

    // A terminal plans with a copy of the caller's options, so every setting
    // reaches the plan, and leaves the caller's options as they were.
    @Test
    void testATerminalCopiesTheCallersOptions() {
        final var options = EngineOptions.builder().maxOutputRows(2L).build();
        final var before = options.toBuilder().build();
        final var other = ok(DataFrame.rows(List.of(row("k", 1L), row("k", 2L))));
        final var crossed = people().join(other, "k", DataFrame.Join.CROSS);
        failsWith(crossed.execute(ScanOptions.defaults(), options), Kind.LIMIT);
        assertEquals(6, ok(crossed.execute()).size());
        assertEquals(before, options);
    }

    // The construction entry points and accessors without operations.
    @Test
    void testAFrameReportsItsTableSchema() {
        final var frame = people();
        assertEquals(List.of("dept", "name", "salary", "age"), frame.columns().orElseThrow());
        assertEquals(DataType.STRING, frame.types().orElseThrow().get("dept"));
        assertEquals(ok(frame.execute()).schema(), frame.schema().orElseThrow());
        final var schema = new Schema(List.of(Field.of("a", DataType.INT64, false)));
        final var empty = DataFrame.of(Table.empty("dataframe", schema));
        assertEquals(0, ok(empty.execute()).size());
        assertEquals(schema, empty.schema().orElseThrow());
        assertEquals(List.of(1L), text(ok(ok(DataFrame.rows(List.of(row("a", 1L)), schema)).execute()), "a").stream()
                .map(Long::valueOf).toList());
        failsWith(DataFrame.rows(List.of(row("b", 1L)), schema), Kind.INVALID);
    }

    // A frame with no operations returns its own table.
    @Test
    void testANoOpExecuteReturnsTheSourceTable() {
        final var table = ok(people().execute());
        assertSame(table, ok(DataFrame.of(table).execute()));
    }

    /**
     * {@code tail} refuses a negative count before running.
     */
    @Test
    void testANegativeTailIsInvalidAsANegativeHeadIs() {
        final var frame = DataFrame.of(ok(Table.rows("t", List.of(row("k", "a", "x", 1L), row("k", "a", "x", 5L),
                row("k", "b", "x", 3L)))));
        failsWith(frame.head(-3), Kind.INVALID, "-3");
        assertEquals("TAIL must be non-negative, got -3", failsWith(frame.tail(-3), Kind.INVALID, "-3").message());
        assertEquals(List.of(5L, 3L), ok(frame.tail(2)).column("x").value().orElseThrow().values());
    }

    /**
     * A frame's failures are Errs, with plain messages.
     */
    @Test
    void testDataFrameFailuresAreErrWithPlainMessages() {
        final var frame = ok(DataFrame.rows(List.of(Map.of("a", 1L, "b", "x"))));
        final var failures = List.of(frame.select(List.of("nope")).execute(), frame.drop(List.of("nope")).execute(),
                frame.rename(Map.of("nope", "z")).execute(), frame.rename(Map.of("a", "b")).execute(),
                frame.limit(-1).execute(), frame.sample(-0.5).execute(),
                frame.agg(DataFrame.Aggregate.of("b", "SUM")).execute(), frame.withColumn("c", "a + 'x'").execute(),
                frame.union(ok(DataFrame.rows(List.of(Map.of("k", 1L))))).execute(), frame.filter("a >").execute());
        for (final var result : failures) {
            final var message = err(result).message();
            for (final var prefix : List.of("Invalid argument", "Bad state", "Exception:")) {
                assertFalse(message.contains(prefix), message);
            }
        }
    }

    @Nested
    class DecimalColumnsKeepTheirScale {

        private SQLEngine engine;
        private DataFrame frame;

        @BeforeEach
        void setup() {
            // 1.50, 2.75, 10.00 at decimal(4,2), built through SQL.
            engine = ok(SQLEngine.open(EngineOptions.defaults()));
            ok(engine.register("r", ok(Table.rows("r", List.of(row("k", "a", "x", 1.5), row("k", "a", "x", 2.75),
                    row("k", "b", "x", 10.0))))));
            frame = DataFrame.of(ok(engine.execute("SELECT k, CAST(x AS DECIMAL(4,2)) AS d FROM r")));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        @Test
        void testSelectRenameWithColumnAndDrop() {
            final var decimals = List.of("1.50", "2.75", "10.00");
            assertEquals(decimals, text(ok(frame.select(List.of("d")).execute()), "d"));
            assertEquals(decimals, text(ok(frame.rename(Map.of("d", "e")).execute()), "e"));
            assertEquals(decimals, text(ok(frame.withColumn("z", "k").execute()), "d"));
            assertEquals(decimals, text(ok(frame.drop(List.of("k")).execute()), "d"));
        }

        @Test
        void testGroupBySumsAtTheColumnScale() {
            final var sums = ok(frame.groupBy(List.of("k")).agg(DataFrame.Aggregate.of("d", "SUM")).execute());
            final var found = new LinkedHashMap<Object, String>();
            for (final var row : sums.rows()) {
                found.put(row.get("k"), String.valueOf(row.get("d")));
            }
            assertEquals(Map.of("a", "4.25", "b", "10.00"), found);
        }

        @Test
        void testFilterComparesDecimalValues() {
            assertEquals(2, ok(frame.filter("d > 2").execute()).size());
            assertEquals(1, ok(frame.filter("d == 2.75").execute()).size());
        }

        @Test
        void testRowsRoundTripThroughTableFromRows() {
            final var table = ok(frame.execute());
            final var back = ok(Table.rows("back", table.rows()));
            assertEquals(DataType.DECIMAL, back.schema().field("d").orElseThrow().type());
            assertEquals(List.of("1.50", "2.75", "10.00"), text(back, "d"));
        }

        @Test
        void testAChunkRowIsADecimal() {
            final var table = ok(frame.execute());
            assertEquals("1.50", String.valueOf(table.chunks().getFirst().row(0).get("d")));
        }
    }

    @Nested
    class Ops {

        @Test
        void testAFrameWhoseSchemaCannotBeDerivedReportsNone() {
            final var bad = people().select(List.of("nope"));
            assertTrue(bad.schema().isEmpty());
            assertTrue(bad.columns().isEmpty());
            failsWith(bad.execute(), Kind.INVALID);
        }

        @Test
        void testFilterRejectsAStringComparedWithANumericColumn() {
            for (final var predicate : List.of("salary == '100'", "salary > '90'")) {
                failsWith(people().filter(predicate).execute(), Kind.INVALID, "number");
            }
            // An unquoted word is a column name, as in SQL.
            failsWith(people().filter("age < thirty").execute(), Kind.INVALID, "Unknown column: thirty");
            final var table = ok(people().filter("salary >= 100").execute());
            assertEquals(List.of("A", "B"), table.column("name").value().orElseThrow().values());
        }

        @Test
        void testFilterIgnoresWhitespaceAroundAStringLiteral() {
            for (final var predicate : List.of("name = 'B' ", " 'B' = name", "age > 10 AND name = 'B'\n")) {
                assertEquals(List.of("B"), ok(people().filter(predicate).execute()).column("name").value().orElseThrow()
                        .values(), predicate);
            }
        }

        @Test
        void testFilterComparesATemporalColumnWithAString() {
            final var events = DataFrame.of(ok(Table.of("e", List.of(
                    ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L), false)),
                    ok(ListColumn.of("t", DataType.TIMESTAMP, List.of(Instant.parse("2024-05-01T00:00:00Z"),
                            Instant.parse("2024-07-01T00:00:00Z"))))),
                    new Schema(List.of(Field.of("id", DataType.INT64), Field.of("t", DataType.TIMESTAMP))))));
            final var table = ok(events.filter("t > '2024-06-01'").execute());
            assertEquals(List.of(2L), table.column("id").value().orElseThrow().values());
            failsWith(events.filter("t > 'soon'").execute(), Kind.INVALID);
        }

        // A negative limit or offset is INVALID at the terminal, and the schema is kept.
        @Test
        void testANegativeLimitOrOffsetIsInvalid() {
            final var negative = people().limit(-1);
            assertEquals(List.of("dept", "name", "salary", "age"), negative.columns().orElseThrow());
            failsWith(negative.execute(), Kind.INVALID, "LIMIT must be non-negative, got -1");
            failsWith(people().limit(1, -1).execute(), Kind.INVALID, "OFFSET must be non-negative, got -1");
        }

        // orderBy on an unknown column is INVALID at the terminal, with the engine's message.
        @Test
        void testOrderByAnUnknownColumnIsInvalid() {
            final var frame = people().orderBy("nope", true);
            assertEquals(List.of("dept", "name", "salary", "age"), frame.columns().orElseThrow());
            failsWith(frame.execute(), Kind.INVALID, "Unknown column: nope");
        }

        @Test
        void testAppliesASynchronousTableTransformer() {
            final var table = ok(people().transform(source -> source.head(1)).execute());
            assertEquals(1, table.size());
            assertEquals("A", table.column("name").value().orElseThrow().value(0));
        }

        @Test
        void testThrowsWhenOperationsArePending() {
            final var frame = people().filter("salary > 90");
            assertThrows(IllegalStateException.class, () -> frame.transform(table -> table));
        }

        @Nested
        class OrderByNullPlacement {

            private static DataFrame numbers() {
                return ok(DataFrame.rows(List.of(row("x", 5L), row("x", null), row("x", 3L))));
            }

            private static List<Object> values(final DataFrame frame, final String column) {
                return ok(frame.execute()).column(column).value().orElseThrow().values();
            }

            @Test
            void testNullsSortLastInBothDirectionsAsSQL() {
                assertEquals(Arrays.asList(5L, 3L, null), values(numbers().orderBy("x", false), "x"));
                assertEquals(Arrays.asList(3L, 5L, null), values(numbers().orderBy("x", true), "x"));
            }

            @Test
            void testOrderByIsAscendingByDefault() {
                assertEquals(Arrays.asList(3L, 5L, null), values(numbers().orderBy("x"), "x"));
            }

            @Test
            void testABooleanColumnSortsFalseBeforeTrue() {
                final var flags = ok(DataFrame.rows(List.of(row("id", 1L, "flag", true), row("id", 2L, "flag", false),
                        row("id", 3L, "flag", true), row("id", 4L, "flag", false))));
                assertEquals(List.of(false, false, true, true), values(flags.orderBy("flag", true), "flag"));
                assertEquals(List.of(true, true, false, false), values(flags.orderBy("flag", false), "flag"));
            }

            @Test
            void testANullBooleanSortsLastInBothDirections() {
                final var flags = ok(DataFrame.rows(List.of(row("flag", true), row("flag", false), row("flag", null),
                        row("flag", true), row("flag", false))));
                assertEquals(Arrays.asList(false, false, true, true, null),
                        values(flags.orderBy("flag", true), "flag"));
                assertEquals(Arrays.asList(true, true, false, false, null),
                        values(flags.orderBy("flag", false), "flag"));
            }

            @Test
            void testOrderByThenLimitRunsAsATopNSort() {
                final var plan = ok(numbers().orderBy("x", true).limit(2).plan());
                final var limit = assertInstanceOf(PhysicalLimit.class, plan);
                assertInstanceOf(PhysicalTopN.class, limit.input());
                assertEquals(List.of(3L, 5L), values(numbers().orderBy("x", true).limit(2), "x"));
            }
        }

        @Nested
        class PlanFusionChainedOpsRunAsOneStreamedPlan {

            @Test
            void testFilterSelectLimitFusesAndLimitShortCircuits() {
                final var rows = new ArrayList<Map<String, Object>>();
                for (var i = 0L; i < 1000; i++) {
                    rows.add(row("id", i, "v", i * 2, "extra", "x" + i));
                }
                final var out = ok(ok(DataFrame.rows(rows)).filter("id >= 100").select(List.of("id", "v")).limit(3)
                        .execute()).rows();
                assertEquals(List.of(row("id", 100L, "v", 200L), row("id", 101L, "v", 202L),
                        row("id", 102L, "v", 204L)), out);
            }
        }

        @Nested
        class WithColumn {

            @Test
            void testArithmeticOnADecimalColumnKeepsItDecimal() {
                final var column = ok(ListColumn.of("d", DataType.DECIMAL,
                        List.of(BigInteger.valueOf(150), BigInteger.valueOf(-25))));
                final var prices = DataFrame.of(ok(Table.of("p", List.of(column),
                        new Schema(List.of(Field.decimal("d", 10, 2))))));
                final var table = ok(prices.withColumn("z", "d * 2").execute());
                assertEquals(DataType.DECIMAL, table.schema().field("z").orElseThrow().type());
                assertEquals(List.of("3.00", "-0.50"), text(table, "z"));
            }

            @Test
            void testComputesAnArithmeticColumn() {
                final var rows = ok(people().withColumn("bonus", "salary * 2").execute()).rows();
                assertEquals(200L, rows.getFirst().get("bonus"));
                assertEquals(160L, rows.get(2).get("bonus"));
            }

            @Test
            void testAddsAConstantColumn() {
                final var table = ok(people().withColumn("flag", "1").execute());
                assertTrue(table.rows().stream().allMatch(row -> Long.valueOf(1).equals(row.get("flag"))));
            }

            @Test
            void testANegativeLiteralOperandParses() {
                // `salary * -1` is a product with a negative literal, never the unknown column "salary *".
                final var table = ok(people().withColumn("neg", "salary * -1").execute());
                assertEquals(-100L, table.rows().getFirst().get("neg"));
                final var less = ok(people().withColumn("less", "salary - -5").execute());
                assertEquals(105L, less.rows().getFirst().get("less"));
            }
        }

        @Nested
        class ColumnarParity6 {

            @Test
            void testWithColumnReplacesAnExistingColumnInPlace() {
                final var table = ok(people().withColumn("salary", "salary + 1").execute());
                // Not duplicated.
                assertEquals(1, table.schema().names().stream().filter("salary"::equals).count());
                assertEquals(101L, table.rows().getFirst().get("salary"));
            }

            @Test
            void testWithColumnFloatResultAndDivideByZeroIsAnError() {
                final var table = ok(people().withColumn("half", "salary / 2").execute());
                assertEquals(50.0, table.rows().getFirst().get("half"));
                // Division by zero is an error, never NULL or NaN.
                failsWith(people().withColumn("z", "salary / 0").execute(), Kind.INVALID, "division by zero");
            }

            @Test
            void testWithColumnNumericPlusOnStringsThrowsNoConcatenation() {
                final var frame = ok(DataFrame.rows(List.of(row("a", "x", "b", "y"))));
                failsWith(frame.withColumn("c", "a + b").execute(), Kind.INVALID);
            }
        }

        @Nested
        class Drop {

            @Test
            void testRemovesNamedColumnsPreservesTheRest() {
                final var table = ok(people().drop(List.of("salary", "age")).execute());
                assertEquals(List.of("dept", "name"), table.schema().names());
                final var rows = table.rows();
                assertEquals(3, rows.size());
                assertEquals(Set.of("dept", "name"), rows.getFirst().keySet());
                assertEquals("A", rows.getFirst().get("name"));
            }
        }

        @Nested
        class Rename {

            @Test
            void testRenamesAColumnKeepingItsData() {
                final var table = ok(people().rename(Map.of("name", "employee")).execute());
                assertTrue(table.schema().names().contains("employee"));
                assertFalse(table.schema().names().contains("name"));
                assertEquals("A", table.column("employee").value().orElseThrow().value(0));
                assertEquals("C", table.column("employee").value().orElseThrow().value(2));
            }
        }
    }

    @Nested
    class DataFrameArithmeticIsLeftAssociativeWithinAPrecedenceLevel {

        // a - b - c computes (a - b) - c.
        @Test
        void testAMinusBMinusCComputesAMinusBMinusC() {
            final var frame = ok(DataFrame.rows(List.of(row("a", 10L, "b", 3L, "c", 2L)))).withColumn("r", "a - b - c");
            // (10 - 3) - 2 = 5, not 10 - (3 - 2) = 9.
            assertEquals(5L, ok(frame.execute()).column("r").value().orElseThrow().value(0));
        }

        // a / b / c computes (a / b) / c.
        @Test
        void testAOverBOverCComputesAOverBOverC() {
            final var frame = ok(DataFrame.rows(List.of(row("a", 100.0, "b", 5.0, "c", 2.0))))
                    .withColumn("r", "a / b / c");
            // (100 / 5) / 2 = 10, not 100 / (5 / 2) = 40.
            assertEquals(10.0, ok(frame.execute()).column("r").value().orElseThrow().value(0));
        }
    }

    @Nested
    class EngineExecution {

        private DataFrame frame() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("Dept Name", DataType.STRING, false)));
            return DataFrame.of(ok(Table.of("t", List.of(
                    ok(IntegerColumn.of("id", DataType.INT64, List.of(1L, 2L, 3L, 4L, 5L), false)),
                    ok(ListColumn.of("Dept Name", DataType.STRING, List.of("x", "x", "y", "y", "z"), false))),
                    schema)));
        }

        private List<Object> ids(final DataFrame frame) {
            return ok(frame.execute()).column("id").value().orElseThrow().values();
        }

        @Nested
        class DataFrameFilterOnTheVectorizedEngine {

            @Test
            void testSingleComparisonStillWorksBackwardCompatible() {
                assertEquals(List.of(3L, 4L, 5L), ids(frame().filter("id >= 3")));
            }

            @Test
            void testQuotedColumnNamesWithSpacesAndEqualsEqualsWork() {
                final var table = ok(frame().filter("\"Dept Name\" == 'y'").execute());
                assertEquals(2, table.size());
                assertEquals(List.of(3L, 4L), table.column("id").value().orElseThrow().values());
            }

            @Test
            void testANDNewCapability() {
                assertEquals(List.of(2L, 3L, 4L), ids(frame().filter("id >= 2 AND id <= 4")));
            }

            @Test
            void testORNewCapability() {
                assertEquals(List.of(1L, 5L), ids(frame().filter("id == 1 OR id == 5")));
            }

            @Test
            void testMixedANDORWithAQuotedSpacedName() {
                // OR is lower precedence: (Dept = 'x') OR (id >= 4 AND id <= 5) gives ids 1, 2, 4, 5.
                assertEquals(List.of(1L, 2L, 4L, 5L),
                        ids(frame().filter("\"Dept Name\" = 'x' OR id >= 4 AND id <= 5")));
            }

            @Test
            void testFilterPreservesTypedNumericColumnOutput() {
                assertInstanceOf(IntegerColumn.class,
                        ok(frame().filter("id > 2").execute()).column("id").value().orElseThrow());
            }

            @Test
            void testANonBooleanOrAnEmptyPredicateFails() {
                // A condition must be boolean, unlike DuckDB.
                failsWith(frame().filter("id - 1").execute(), Kind.INVALID);
                failsWith(frame().filter("").execute(), Kind.INVALID);
            }
        }

        @Nested
        class DataFrameDistinctOnTheEngine {

            @Test
            void testDedupesRowsPreservingFirstSeenOrderTypedKey() {
                final var frame = DataFrame.of(ok(Table.of("t", List.of(
                        ok(IntegerColumn.of("a", DataType.INT64, List.of(1L, 1L, 2L, 2L), false)),
                        ok(ListColumn.of("b", DataType.STRING, List.of("p", "p", "q", "q"), false))),
                        new Schema(List.of(Field.of("a", DataType.INT64, false),
                                Field.of("b", DataType.STRING, false))))));
                final var table = ok(frame.distinct().execute());
                assertEquals(2, table.size());
                assertEquals(List.of(1L, 2L), table.column("a").value().orElseThrow().values());
                assertInstanceOf(IntegerColumn.class, table.column("a").value().orElseThrow());
            }
        }
    }

    // Decimal scale threading through a frame's operations.
    @Nested
    class DecimalScaleThreading {

        @Test
        void testDataFrameDistinctKeepsTheDecimalScale() {
            // Mixed int and float infers decimal(2,1): unscaled 15, 35, 20.
            final var source = ok(Table.rows("t", List.of(row("d", 1.5), row("d", 3.5), row("d", 2L))));
            final var result = ok(DataFrame.of(source).distinct().execute());
            assertEquals(1, result.schema().field("d").orElseThrow().scale());
            assertEquals(Set.of("1.5", "3.5", "2.0"),
                    result.rows().stream().map(row -> String.valueOf(row.get("d"))).collect(Collectors.toSet()));
        }
    }

    @Nested
    class NoOpDataFrameExecuteHonorsCaps {

        @Test
        void testExecuteMaxRows1ThrowsOnA2RowNoOpPlan() {
            final var frame = ok(DataFrame.rows(List.of(row("a", 1L), row("a", 2L))));
            failsWith(frame.execute(ScanOptions.builder().maxRows(1L).build(), EngineOptions.defaults()), Kind.LIMIT);
        }

        @Test
        void testUnderTheCapANoOpExecuteReturnsTheTable() {
            final var frame = ok(DataFrame.rows(List.of(row("a", 1L))));
            assertEquals(1, ok(frame.execute(ScanOptions.builder().maxRows(10L).build(), EngineOptions.defaults()))
                    .size());
        }
    }

    @Nested
    class Scan {

        @TempDir
        Path directory;

        private DataFrame frame(final Storage storage) throws IOException {
            final var path = Files.writeString(directory.resolve("data.csv"), "id,name\n1,a\n2,b\n3,c\n");
            final var location = Location.file(path.toString());
            final var schema = ok(ok(Formats.installed().open(storage, location, Context.empty())).schema())
                    .orElseThrow();
            return DataFrame.scan(storage, location, schema);
        }

        // A scan frame executes its file in a spill session of its own.
        @Test
        void testAScanFrameExecutesItsFileInASpillSessionOfItsOwn() throws IOException {
            final var storage = new Watched();
            final var frame = frame(storage);
            assertEquals(List.of("id", "name"), frame.columns().orElseThrow());
            final var table = ok(frame.execute());
            assertEquals(List.of("1", "2", "3"), text(table, "id"));
            assertEquals(List.of("a", "b", "c"), text(table, "name"));
            // Read on the engine's large-stack thread, under a session in the default base, removed afterwards.
            assertFalse(storage.sessions.isEmpty());
            assertEquals(List.of("dataframe"), storage.threads.stream().distinct().toList());
            for (final var session : storage.sessions) {
                assertEquals(Session.base(), session.getParent());
                assertFalse(Files.exists(session));
            }
        }

        // Options that set a spill directory are used as they are, and nothing is removed.
        @Test
        void testAScanFrameSpillsIntoTheOptionsDirectory() throws IOException {
            final var storage = new Watched();
            final var spill = Files.createDirectory(directory.resolve("spill"));
            ok(frame(storage).execute(ScanOptions.defaults(), EngineOptions.builder().directory(spill).build()));
            assertEquals(List.of(spill), storage.sessions.stream().distinct().toList());
            assertTrue(Files.isDirectory(spill));
        }

        // A scan frame's caps apply to its result.
        @Test
        void testAScanFrameHonorsTheCaps() throws IOException {
            final var caps = ScanOptions.builder().maxRows(2L).build();
            failsWith(frame(new LocalStorage()).execute(caps, EngineOptions.defaults()), Kind.LIMIT,
                    "DataFrame result exceeds maxRows=2");
        }

        // A scan is an operation pending, so the frame has no table to transform.
        @Test
        void testTransformThrowsWhenAScanIsPending() throws IOException {
            final var frame = frame(new LocalStorage());
            assertEquals("transform() cannot apply pending operations; call execute() first",
                    assertThrows(IllegalStateException.class, () -> frame.transform(table -> table)).getMessage());
        }

        /**
         * The local file system, noting the spill session and thread of each open made while a session is in force,
         * and creating that session's directory as a spill would, so its removal can be seen.
         */
        private static final class Watched implements Storage {

            private final LocalStorage local = new LocalStorage();
            private final List<Path> sessions = new CopyOnWriteArrayList<>();
            private final List<String> threads = new CopyOnWriteArrayList<>();

            @Override
            public String scheme() {
                return local.scheme();
            }

            @Override
            public Result<Input, ErrorDetails> open(final Location location) {
                Session.current().ifPresent(session -> {
                    Session.touch(session.directory());
                    sessions.add(session.directory());
                    threads.add(Thread.currentThread().getName());
                });
                return local.open(location);
            }

            @Override
            public Result<Output, ErrorDetails> create(final Location location) {
                return local.create(location);
            }

            @Override
            public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
                return local.publish(location, bytes);
            }

            @Override
            public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
                return local.list(prefix, recursive);
            }

            @Override
            public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
                return local.stat(location);
            }

            @Override
            public Result<Void, ErrorDetails> delete(final Location location) {
                return local.delete(location);
            }

            @Override
            public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
                return local.confine(root, location);
            }
        }
    }
}
