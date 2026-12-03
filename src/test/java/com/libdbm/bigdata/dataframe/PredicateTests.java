package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.Kind;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Filter predicates over names that need quoting.
 */
class PredicateTests {

    private static DataFrame frame() {
        return ok(DataFrame.rows(List.of(row("id", 1L, "age", 30L), row("id", 2L, "age", null))));
    }

    // A filter keeps the schema, even when its predicate cannot be lowered.
    @Test
    void testAFilterKeepsTheSchema() {
        assertEquals(List.of("id", "age"), frame().filter("age >").columns().orElseThrow());
        assertEquals(List.of("id", "age"), frame().filter("nope = 1").columns().orElseThrow());
    }

    // An aggregate or a subquery in a predicate fails at the terminal. The aggregate's message names the function, as
    // the engine's does.
    @Test
    void testAnAggregateOrASubqueryInAPredicateFailsAtTheTerminal() {
        failsWith(frame().filter("SUM(age) > 1").execute(), Kind.INVALID,
                "An aggregate function is not allowed in a row expression: SUM");
        failsWith(frame().filter("id IN (SELECT 1)").execute(), Kind.UNSUPPORTED,
                "IN (SELECT …) is only supported as a top-level WHERE condition; elsewhere, use a JOIN or list the "
                        + "values explicitly");
        failsWith(frame().filter("age >").execute(), Kind.INVALID,
                "SQL Parse Error at line 1, column 5: end of input expected");
    }

    // filter and withColumn match an unquoted name in any case, through the pass SQL takes; a quoted name matches
    // exactly.
    @Test
    void testFilterAndWithColumnMatchAnUnquotedNameInAnyCase() {
        assertEquals(List.of(1L), ok(frame().filter("AGE > 1").execute()).column("id").value().orElseThrow().values());
        assertEquals(List.of(31L), ok(frame().withColumn("next", "Age + 1").filter("ID = 1").execute())
                .column("next").value().orElseThrow().values());
        failsWith(frame().filter("\"AGE\" > 1").execute(), Kind.INVALID, "Unknown column: AGE");
    }

    @Test
    void testANameTwoColumnsShareOnlyByCaseIsAmbiguous() {
        final var frame = ok(DataFrame.rows(List.of(row("id", 1L, "ID", 2L))));
        failsWith(frame.filter("Id = 1").execute(), Kind.INVALID, "Ambiguous column \"Id\": id, ID differ only in "
                + "case; quote it to choose one, e.g. \"id\"");
        failsWith(frame.withColumn("x", "iD + 1").execute(), Kind.INVALID, "Ambiguous column \"iD\"");
        assertEquals(List.of(2L), ok(frame.filter("\"ID\" = 2").execute()).column("ID").value().orElseThrow().values());
    }

    @Nested
    class DataFramePredicateTests {

        @Test
        void testHandlesColumnNamesWithSpaces() {
            final var frame = ok(DataFrame.rows(List.of(
                    row("First Name", "Alice", "Last Name", "Smith", "Age", 30L, "Status", "Active"),
                    row("First Name", "Bob", "Last Name", "Jones", "Age", 25L, "Status", "Inactive"),
                    row("First Name", "Charlie", "Last Name", "Brown", "Age", 35L, "Status", "Active"),
                    row("First Name", "David", "Last Name", "Wilson", "Age", 28L, "Status", "Active"))));

            // Column names containing spaces.
            final var first = ok(frame.filter("\"First Name\" == 'Alice'").execute());
            assertEquals(1, first.size());
            assertEquals("Alice", first.rows().getFirst().get("First Name"));

            // A different operator.
            assertEquals(2, ok(frame.filter("Age >= 30").execute()).size());

            // Several words in a column name.
            assertEquals(3, ok(frame.filter("\"Last Name\" != 'Smith'").execute()).size());
        }

        @Test
        void testHandlesColumnNamesWithSpecialCharacters() {
            final var frame = ok(DataFrame.rows(List.of(row("Special-Column", "A", "Value", 100L),
                    row("Special-Column", "B", "Value", 200L), row("Special-Column", "A", "Value", 150L))));
            assertEquals(2, ok(frame.filter("\"Special-Column\" == 'A'").execute()).size());
        }

        @Test
        void testHandlesVariousPredicateFormats() {
            final var frame = ok(DataFrame.rows(List.of(
                    row("Product Name", "Widget A", "Price", 10.99, "In Stock", true),
                    row("Product Name", "Widget B", "Price", 25.50, "In Stock", false),
                    row("Product Name", "Widget C", "Price", 15.00, "In Stock", true))));

            // Decimal values.
            final var priced = ok(frame.filter("Price > 15.0").execute());
            assertEquals(1, priced.size());
            assertEquals("Widget B", priced.rows().getFirst().get("Product Name"));

            // Boolean values.
            assertEquals(2, ok(frame.filter("\"In Stock\" == true").execute()).size());

            // A string containing spaces.
            assertEquals(1, ok(frame.filter("\"Product Name\" == 'Widget A'").execute()).size());
        }

        @Test
        void testHandlesEdgeCases() {
            final var frame = ok(DataFrame.rows(List.of(row("Column With Many Spaces", "Value 1", "Normal", 100L),
                    row("Column With Many Spaces", "Value 2", "Normal", 200L))));
            final var table = ok(frame.filter("\"Column With Many Spaces\" == 'Value 1'").execute());
            assertEquals(1, table.size());
            assertEquals(100L, table.rows().getFirst().get("Normal"));
        }

        @Test
        void testThrowsErrorForInvalidPredicates() {
            final var frame = ok(DataFrame.rows(List.of(row("Name", "Alice", "Age", 30L))));
            // A comparison missing its right side.
            failsWith(frame.filter("Name >").execute(), Kind.INVALID);
            // A completely invalid predicate.
            failsWith(frame.filter("").execute(), Kind.INVALID);
        }
    }
}
