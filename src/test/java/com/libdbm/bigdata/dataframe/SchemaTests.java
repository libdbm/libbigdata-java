package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The schema a frame derives ahead of execution, builders that never throw, and how its operations resolve names
 * over a schema whose fields are qualified by side, as a join leaves them.
 */
class SchemaTests {

    /**
     * A frame over a table holding {@code id}, and {@code name} of side {@code p} and of side {@code d}, as a join.
     */
    private static DataFrame sides() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("name", DataType.STRING)
                .withQualifier("p"), Field.of("name", DataType.STRING).withQualifier("d")));
        return DataFrame.of(ok(Table.of("t", List.of(ok(ListColumn.of("id", DataType.INT64, List.of(1L))),
                ok(ListColumn.of("name", DataType.STRING, List.of("Alice"))),
                ok(ListColumn.of("name", DataType.STRING, List.of("Engineering")))), schema)));
    }

    // Each projection derives its schema, keeping types, order and the replaced column's place.
    @Test
    void testEachProjectionDerivesItsSchema() {
        final var frame = ok(DataFrame.rows(List.of(row("a", 1L, "b", "x", "c", 2.5))));
        assertEquals(List.of("c", "a"), frame.select(List.of("c", "a")).columns().orElseThrow());
        assertEquals(List.of("a", "c"), frame.drop(List.of("b")).columns().orElseThrow());
        assertTrue(frame.drop(List.of("b", "missing")).columns().isEmpty());
        final var renames = new LinkedHashMap<String, String>();
        renames.put("b", "e");
        renames.put("c", "m");
        assertEquals(List.of("a", "e", "m"), frame.rename(renames).columns().orElseThrow());
        assertTrue(frame.rename(Map.of("missing", "m")).columns().isEmpty());
        final var replaced = frame.withColumn("b", "a * 2");
        assertEquals(List.of("a", "b", "c"), replaced.columns().orElseThrow());
        assertEquals(DataType.INT64, replaced.types().orElseThrow().get("b"));
        assertEquals(DataType.FLOAT64, frame.withColumn("d", "c / 2").types().orElseThrow().get("d"));
    }

    // A frame whose schema cannot be derived stays so, and the terminal reports why.
    @Test
    void testAnUnderivableSchemaIsEmptyAndTheTerminalReportsWhy() {
        final var frame = ok(DataFrame.rows(List.of(row("a", 1L, "b", 2L))));
        final var duplicate = frame.rename(Map.of("a", "b"));
        assertTrue(duplicate.schema().isEmpty());
        failsWith(duplicate.execute(), Kind.INVALID, "Duplicate field name: b");
        final var after = duplicate.select(List.of("b"));
        assertTrue(after.schema().isEmpty());
        // Returned when the select is lowered over the rename, not thrown and caught by the runner's backstop.
        assertNull(failsWith(after.execute(), Kind.INVALID, "Duplicate field name: b").cause());
        failsWith(frame.withColumn("c", "1 +").execute(), Kind.INVALID, "SQL Parse Error at line 1, column 3");
        failsWith(frame.withColumn("c", "(SELECT 1)").execute(), Kind.UNSUPPORTED,
                "Unsupported SQL expression: SubqueryExpression");
        failsWith(frame.withColumn("c", "SUM(a)").execute(), Kind.INVALID,
                "An aggregate function is not allowed in a row expression");
        failsWith(frame.withColumn("c", "dataframe.a").execute(), Kind.INVALID, "Unknown column: dataframe.a");
        assertTrue(frame.withColumn("c", "1 +").schema().isEmpty());
    }

    // An expression too deep to derive on the caller's small stack leaves the schema empty, and the terminal, on its
    // large stack, runs it.
    @Test
    void testAnExpressionTooDeepForTheCallersStackLeavesTheSchemaEmpty() throws InterruptedException {
        final var frame = ok(DataFrame.rows(List.of(row("id", 1L))));
        final var sum = String.join(" + ", Collections.nCopies(4000, "id"));
        final var added = new AtomicReference<DataFrame>();
        final var thrown = new AtomicReference<Throwable>();
        final var caller = Thread.ofPlatform().stackSize(64 << 10).start(() -> {
            try {
                added.set(frame.withColumn("x", sum));
            } catch (final Throwable error) {
                thrown.set(error);
            }
        });
        caller.join();
        assertNull(thrown.get());
        assertTrue(added.get().schema().isEmpty());
        assertEquals(List.of(4000L), ok(added.get().execute()).column("x").value().orElseThrow().values());
    }

    // Name resolution and its derived columns. A name as the frame reports it, numbered, picks its field: a bare name
    // two sides have is the first. Only the derived schemas are checked: a source table never holds a name twice
    // (only a join's plan does).
    @Test
    void testANumberedNamePicksItsField() {
        final var frame = sides();
        assertEquals(List.of("id", "name", "name_1"), frame.columns().orElseThrow());
        assertEquals(List.of("name_1", "id"), frame.select(List.of("name_1", "id")).columns().orElseThrow());
        assertEquals(List.of("id", "name_1"), frame.drop(List.of("name")).columns().orElseThrow());
        assertEquals(List.of("id", "name"), frame.drop(List.of("name_1")).columns().orElseThrow());
        assertEquals(List.of("id", "person", "name_1"), frame.rename(Map.of("name", "person")).columns()
                .orElseThrow());
        assertEquals(List.of("name"), frame.select(List.of("name")).columns().orElseThrow());
    }

    @Nested
    class DataFrameEagerSchemaDerivation7 {

        @Test
        void testWithColumnThenSelectSeesTheNewColumn() {
            final var frame = ok(DataFrame.rows(List.of(row("a", 1L), row("a", 2L))));
            final var added = frame.withColumn("x", "a + 1");
            assertTrue(added.columns().orElseThrow().containsAll(List.of("a", "x")));
            // Must not fail on the derived schema.
            final var selected = added.select(List.of("x"));
            assertEquals(List.of("x"), selected.columns().orElseThrow());
        }

        @Test
        void testJoinExposesBothSidesInColumns() {
            final var left = ok(DataFrame.rows(List.of(row("id", 1L, "l", "a"))));
            final var right = ok(DataFrame.rows(List.of(row("id", 1L, "r", "b"))));
            final var joined = left.join(right, "id");
            assertTrue(joined.columns().orElseThrow().containsAll(List.of("id", "l", "r")));
        }
    }

    @Nested
    class BuildersNeverThrow {

        private final DataFrame frame = DataFrame.of(ok(Table.rows("t", List.of(row("a", 1L)))));

        @Test
        void testAnUnknownAggregateFunctionIsAnErrFromExecute() {
            final var built = frame.agg(DataFrame.Aggregate.of("a", "median_of_nothing"));
            failsWith(built.execute(), Kind.INVALID, "median_of_nothing");
        }

        @Test
        void testAnUnknownColumnInSelectIsAnErrFromExecute() {
            final var built = frame.select(List.of("nope"));
            failsWith(built.execute(), Kind.INVALID, "nope");
        }

        @Test
        void testABadWithColumnExpressionIsAnErrFromExecute() {
            final var built = frame.withColumn("b", "nope + 1");
            failsWith(built.execute(), Kind.INVALID);
        }
    }
}
