package com.libdbm.bigdata.dataframe;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.dataframe.DataFrameTests.people;
import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * {@code union}: its names, types and schema, and frames with different column counts as a schema error.
 */
class UnionTests {

    // The union takes this frame's names and the common type per position, its schema derived ahead
    // of execution; one that cannot be derived leaves none, and the terminal reports why.
    @Test
    void testAUnionDerivesItsSchema() {
        final var ints = DataFrame.of(ok(Table.rows("i", List.of(row("n", 1L)))));
        final var floats = DataFrame.of(ok(Table.rows("f", List.of(row("x", 1.5)))));
        final var union = ints.union(floats);
        assertEquals(List.of("n"), union.columns().orElseThrow());
        assertEquals(DataType.FLOAT64, union.types().orElseThrow().get("n"));
        assertEquals(List.of(1.0, 1.5), ok(union.execute()).rows().stream().map(row -> row.get("n")).toList());
        final var bad = ints.union(ints.select(List.of("nope")));
        assertTrue(bad.schema().isEmpty());
        failsWith(bad.execute(), Kind.INVALID, "nope");
    }

    // A union of columns with no common type is INVALID, as for a set operation in SQL.
    @Test
    void testAUnionOfColumnsWithNoCommonTypeIsInvalid() {
        final var ints = DataFrame.of(ok(Table.rows("i", List.of(row("n", 1L)))));
        final var strings = DataFrame.of(ok(Table.rows("s", List.of(row("x", "a")))));
        failsWith(ints.union(strings).execute(), Kind.INVALID, "Set operation column 1 has no common type (int64 vs "
                + "string); CAST one branch to the other's type");
    }

    @Nested
    class Union {

        @Test
        void testConcatenatesRowsOfTwoFramesWithTheSameSchema() {
            final var table = ok(people().union(people()).execute());
            assertEquals(6, table.size());
            assertEquals(List.of("dept", "name", "salary", "age"), table.schema().names());
            assertEquals(List.of("A", "B", "C", "A", "B", "C"),
                    table.rows().stream().map(row -> row.get("name")).toList());
        }
    }

    @Nested
    class ColumnAndTableRobustness {

        @Test
        void testUnionOfFramesWithDifferentColumnCountsIsASchemaError() {
            final var left = DataFrame.of(ok(Table.rows("l", List.of(row("a", 1L, "b", 2L)))));
            final var right = DataFrame.of(ok(Table.rows("r", List.of(row("a", 1L)))));
            failsWith(left.union(right).execute(), Kind.SCHEMA, "(2 vs 1)");
            failsWith(right.union(left).execute(), Kind.SCHEMA, "(1 vs 2)");
        }
    }
}
