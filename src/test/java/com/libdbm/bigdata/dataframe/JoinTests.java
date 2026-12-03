package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.dataframe.DataFrameTests.people;
import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code join}: its keys, kinds and names (a column whose name has a dot is taken as written in
 * {@link AggregateTests}), its parity with SQL, non-colliding names left unqualified, and a join over a file scan.
 */
class JoinTests {

    private static DataFrame depts() {
        return ok(DataFrame.rows(List.of(row("dept", "eng", "building", "B1"), row("dept", "ops", "building", "B2"))));
    }

    private static Table table(final String name, final List<Map<String, Object>> rows) {
        return ok(Table.rows(name, rows));
    }

    @Nested
    class Join {

        @Test
        void testInnerJoinKeepsOnlyMatches() {
            final var table = ok(people().join(depts(), "dept").execute());
            // Both eng rows; sales has no match.
            assertEquals(2, table.size());
            assertTrue(table.rows().stream().allMatch(row -> "B1".equals(row.get("building"))));
        }

        @Test
        void testLeftJoinKeepsUnmatchedLeftRowsWithNulls() {
            final var table = ok(people().join(depts(), "dept", DataFrame.Join.LEFT).execute());
            assertEquals(3, table.size());
            final var sales = table.rows().stream().filter(row -> "sales".equals(row.get("dept"))).findFirst()
                    .orElseThrow();
            assertNull(sales.get("building"));
        }

        @Test
        void testAJoinTakesANumberedKeyTheFrameReports() {
            final var p = DataFrame.of(table("p", List.of(row("id", 1L, "dept", "eng", "name", "Ann"),
                    row("id", 2L, "dept", "ops", "name", "Bo"))));
            final var d = DataFrame.of(table("d", List.of(row("dept", "eng", "name", "Engineering"))));
            final var budgets = DataFrame.of(table("b", List.of(row("name_1", "Engineering", "budget", 10L))));
            final var joined = p.join(d, "dept").join(budgets, "name_1");
            final var result = ok(joined.execute());
            // Each USING key first: name_1 (d's name), then dept's join's columns.
            assertEquals(List.of("name_1", "dept", "id", "name", "budget"), result.schema().names());
            assertEquals(result.schema().names(), joined.columns().orElseThrow());
            assertEquals(List.of(Map.of("id", 1L, "dept", "eng", "name", "Ann", "name_1", "Engineering",
                    "budget", 10L)), result.rows());
        }
    }

    /**
     * A join's parity with SQL; the aggregate and withColumn parity cases are in other classes.
     */
    @Nested
    class ColumnarParity6 {

        @Test
        void testRightJoinKeepsUnmatchedRightRowsWithTheirKey() {
            // The join is on a shared column (USING), so its one key column holds the right side's key for rows only
            // the right side has.
            final var table = ok(people().join(depts(), "dept", DataFrame.Join.RIGHT).execute());
            final var ops = table.rows().stream().filter(row -> "B2".equals(row.get("building"))).findFirst()
                    .orElseThrow();
            assertEquals("ops", ops.get("dept"));
        }

        @Test
        void testFullJoinKeepsBothUnmatchedSides() {
            final var rows = ok(people().join(depts(), "dept", DataFrame.Join.FULL).execute()).rows();
            assertTrue(rows.stream()
                    .anyMatch(row -> "B2".equals(row.get("building")) && "ops".equals(row.get("dept"))));
            assertTrue(rows.stream().anyMatch(row -> "sales".equals(row.get("dept")) && row.get("building") == null));
        }

        @Test
        void testCrossJoinIsTheCartesianProduct() {
            // 3 x 2.
            assertEquals(6, ok(people().join(depts(), "dept", DataFrame.Join.CROSS).execute()).size());
        }

        @Test
        void testOneToManyJoinFansOut() {
            final var left = ok(DataFrame.rows(List.of(row("k", 1L, "lv", "x"))));
            final var right = ok(DataFrame.rows(List.of(row("k", 1L, "rv", "a"), row("k", 1L, "rv", "b"))));
            assertEquals(2, ok(left.join(right, "k").execute()).size());
        }
    }

    @Nested
    class JoinColumnNamingParityDataFrameVsSQL {

        @Test
        void testDataFrameJoinLeavesNonCollidingNamesUnqualified() {
            final var a = table("a", List.of(row("k", 1L, "x", 10L), row("k", 2L, "x", 20L)));
            final var b = table("b", List.of(row("k", 1L, "y", 100L), row("k", 2L, "y", 200L)));
            // The coalesced key plus distinct payload columns collide on nothing, so the names stay bare.
            final var result = ok(DataFrame.of(a).join(DataFrame.of(b), "k").execute());
            assertEquals(List.of("k", "x", "y"), result.schema().names());
        }
    }

    @Nested
    class Scan {

        @TempDir
        Path directory;

        private DataFrame scan(final String file, final String text) throws IOException {
            final var path = Files.writeString(directory.resolve(file), text);
            final var location = Location.file(path.toString());
            final var storage = new LocalStorage();
            final var schema = ok(ok(Formats.installed().open(storage, location, Context.empty())).schema())
                    .orElseThrow();
            return DataFrame.scan(storage, location, schema);
        }

        // A file frame on either side is lowered into the one catalog, a shared name numbered.
        @Test
        void testAFileFrameJoinsOnEitherSide() throws IOException {
            final var depts = scan("depts.csv", "dept,name\neng,Engineering\nops,Operations\n");
            final var people = DataFrame.of(table("people", List.of(row("dept", "eng", "name", "Ann"),
                    row("dept", "hr", "name", "Bo"))));
            final var joined = people.join(depts, "dept");
            assertEquals(List.of("dept", "name", "name_1"), joined.columns().orElseThrow());
            final var result = ok(joined.execute());
            assertEquals(joined.columns().orElseThrow(), result.schema().names());
            assertEquals(List.of(Map.of("dept", "eng", "name", "Ann", "name_1", "Engineering")),
                    result.rows());
            final var reversed = ok(depts.join(people, "dept", DataFrame.Join.LEFT).execute());
            assertEquals(List.of("dept", "name", "name_1"), reversed.schema().names());
            assertEquals(2, reversed.size());
        }

        // Two files of one stem join, each under a catalog key of its own.
        @Test
        void testTwoFilesOfOneStemJoin() throws IOException {
            final var left = scan("t.csv", "k,v\n1,a\n2,b\n");
            Files.createDirectory(directory.resolve("other"));
            final var right = scan("other/T.csv", "k,v\n2,c\n3,d\n");
            final var result = ok(left.join(right, "k", DataFrame.Join.FULL).orderBy("k").execute());
            assertEquals(List.of("k", "v", "v_1"), result.schema().names());
            assertEquals(List.of("1 a null", "2 b c", "3 null d"), result.rows().stream()
                    .map(row -> row.get("k") + " " + row.get("v") + " "
                            + row.get("v_1"))
                    .toList());
        }
    }
}
