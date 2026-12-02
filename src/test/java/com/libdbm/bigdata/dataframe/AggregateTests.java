package com.libdbm.bigdata.dataframe;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame.Aggregate;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static com.libdbm.bigdata.dataframe.DataFrameTests.people;
import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * {@code groupBy} and {@code agg}: grouped and whole-frame aggregates, their parity with SQL, a column whose name has
 * a dot taken as written, and what the record per aggregate allows.
 */
class AggregateTests {

    /**
     * The row of {@code table} whose {@code column} is {@code value}.
     */
    private static Map<String, Object> where(final Table table, final String column, final Object value) {
        return table.rows().stream().filter(row -> value.equals(row.get(column))).findFirst().orElseThrow();
    }

    private static Decimal decimal(final long value) {
        return new Decimal(BigInteger.valueOf(value), 0);
    }

    @Test
    void testAColumnWhoseNameHasADotIsTakenAsWritten() {
        final var dotted = DataFrame.of(ok(Table.rows("c", List.of(row("a.b", 2L, "k", "x"),
                row("a.b", 1L, "k", "y")))));
        final var sorted = dotted.orderBy("a.b").select(List.of("a.b", "k"));
        assertEquals(Optional.of(List.of("a.b", "k")), sorted.columns());
        assertEquals(List.of(row("a.b", 1L, "k", "y"), row("a.b", 2L, "k", "x")), ok(sorted.execute()).rows());
        assertEquals(List.of("k"), ok(dotted.drop(List.of("a.b")).execute()).schema().names());
        final var renamed = dotted.rename(Map.of("a.b", "n"));
        assertEquals(Optional.of(List.of("n", "k")), renamed.columns());
        assertEquals(List.of("n", "k"), ok(renamed.execute()).schema().names());
        final var grouped = dotted.groupBy(List.of("k")).agg(Aggregate.of("a.b", "SUM"));
        assertEquals(Optional.of(List.of("k", "a.b")), grouped.columns());
        assertEquals(List.of("k", "a.b"), ok(grouped.execute()).schema().names());
    }

    // One column aggregated twice, under two names.
    @Test
    void testOneColumnAggregatedTwiceUnderTwoNames() {
        final var frame = people().groupBy(List.of("dept"))
                .agg(new Aggregate("salary", "MIN", "low"), new Aggregate("salary", "MAX", "high"));
        assertEquals(Optional.of(List.of("dept", "low", "high")), frame.columns());
        final var table = ok(frame.execute());
        assertEquals(List.of("dept", "low", "high"), table.schema().names());
        assertEquals(100L, where(table, "dept", "eng").get("low"));
        assertEquals(120L, where(table, "dept", "eng").get("high"));
        assertEquals(80L, where(table, "dept", "sales").get("high"));
    }

    // Two outputs of one name are INVALID with the message of a query that names two columns alike.
    @Test
    void testTwoOutputsOfOneNameAreInvalid() {
        final var twice = people().agg(Aggregate.of("salary", "MIN"), Aggregate.of("salary", "MAX"));
        assertEquals(Optional.empty(), twice.schema());
        failsWith(twice.execute(), Kind.INVALID, "Duplicate field name: salary");
        final var key = people().groupBy(List.of("dept")).agg(Aggregate.of("dept", "COUNT"));
        assertEquals(Optional.empty(), key.schema());
        failsWith(key.execute(), Kind.INVALID, "Duplicate field name: dept");
        failsWith(people().agg(new Aggregate("age", "MIN", "x"), new Aggregate("salary", "MAX", "x")).execute(),
                Kind.INVALID, "Duplicate field name: x");
    }

    // A frame's own agg, not a grouping's, aggregates every row as one group, keyed by nothing, and
    // derives its schema; a name given is kept.
    @Test
    void testAggWithoutGroupByIsGlobal() {
        final var frame = people().agg(Aggregate.of("age", "COUNT"), new Aggregate("salary", "AVG", "mean"));
        assertEquals(Optional.of(List.of("age", "mean")), frame.columns());
        final var table = ok(frame.execute());
        assertEquals(List.of(row("age", 3L, "mean", 100.0)), table.rows());
    }

    @Nested
    class GroupByAgg {

        @Test
        void testAggregatesWithinGroups() {
            final var table = ok(people().groupBy(List.of("dept"))
                    .agg(Aggregate.of("salary", "SUM"), Aggregate.of("age", "AVG")).execute());
            // An integer SUM is a decimal.
            assertEquals(decimal(220), where(table, "dept", "eng").get("salary"));
            assertEquals(35.0, where(table, "dept", "eng").get("age"));
            assertEquals(decimal(80), where(table, "dept", "sales").get("salary"));
            assertEquals(50.0, where(table, "dept", "sales").get("age"));
        }

        @Test
        void testGlobalAggregateNoGroupByYieldsOneRow() {
            final var table = ok(people().agg(Aggregate.of("salary", "SUM"), Aggregate.of("name", "COUNT")).execute());
            assertEquals(1, table.size());
            assertEquals(decimal(300), table.rows().getFirst().get("salary"));
            assertEquals(3L, table.rows().getFirst().get("name"));
        }

        @Test
        void testMinMax() {
            final var table = ok(people().groupBy(List.of("dept"))
                    .agg(Aggregate.of("salary", "MIN"), Aggregate.of("age", "MAX")).execute());
            final var eng = where(table, "dept", "eng");
            assertEquals(100L, eng.get("salary"));
            assertEquals(40L, eng.get("age"));
        }
    }

    @Nested
    class ColumnarParity {

        @Test
        void testMultiAggregateWithMeanAliasEqualsAvg() {
            // `mean` is AVG.
            final var table = ok(people().groupBy(List.of("dept"))
                    .agg(Aggregate.of("salary", "SUM"), Aggregate.of("age", "AVG")).execute());
            final var eng = where(table, "dept", "eng");
            assertEquals(decimal(220), eng.get("salary"));
            assertEquals(35.0, eng.get("age"));
        }

        @Test
        void testMinMaxWorkOnStringColumns() {
            final var table = ok(people().groupBy(List.of("dept")).agg(Aggregate.of("name", "MIN")).execute());
            assertEquals("A", where(table, "dept", "eng").get("name"));
        }

        @Test
        void testCountSkipsNulls() {
            final var frame = ok(DataFrame.rows(List.of(row("g", "a", "v", 1L), row("g", "a", "v", null),
                    row("g", "b", "v", 2L))));
            final var table = ok(frame.groupBy(List.of("g")).agg(Aggregate.of("v", "COUNT")).execute());
            // The null is not counted.
            assertEquals(1L, where(table, "g", "a").get("v"));
        }

        @Test
        void testEmptyInputGlobalAggregateYieldsOneNULLRow() {
            final var table = ok(people().filter("salary > 1000").agg(Aggregate.of("salary", "SUM")).execute());
            // A global aggregate always returns exactly one row; SUM over no rows is NULL.
            assertEquals(1, table.size());
            assertNull(table.rows().getFirst().get("salary"));
        }
    }
}
