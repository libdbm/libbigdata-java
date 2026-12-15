package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.dataframe.DataFrameTests.people;
import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The terminals other than {@code execute} and {@code stream}: {@code head} and {@code tail}, the bounded collector,
 * failures reported as an Err, the execution policy reaching a blocking operator, {@code json}, {@code count},
 * {@code show}, {@code print} and {@code cache}; and the public commit outcomes, a grouping within the partition cap,
 * and the caps of the CSV and JSON exports.
 */
class TerminalTests {

    private static List<Object> names(final Table table) {
        return table.column("name").value().orElseThrow().values();
    }

    /**
     * A table of the int64 values {@code values} in a non-null column {@code column}.
     *
     * @param name   the table's name
     * @param column the column's name
     * @param values the values
     * @return the table
     */
    private static Table ints(final String name, final String column, final List<Long> values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of(column, DataType.INT64, values, false))),
                new Schema(List.of(Field.of(column, DataType.INT64, false)))));
    }

    @Nested
    class HeadTail {

        @Test
        void testHeadReturnsTheFirstNRowsInOrder() {
            final var table = ok(people().head(2));
            assertEquals(2, table.size());
            assertEquals(List.of("A", "B"), names(table));
        }

        @Test
        void testTailReturnsTheLastNRowsInOrder() {
            final var table = ok(people().tail(2));
            assertEquals(2, table.size());
            assertEquals(List.of("B", "C"), names(table));
        }

        @Test
        void testHeadWithNBeyondRowCountReturnsAllRows() {
            assertEquals(3, ok(people().head(100)).size());
        }

        // A default of 5 rows, for a frame with operations too.
        @Test
        void testHeadAndTailTakeFiveRowsByDefault() {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 8; i++) {
                rows.add(row("id", (long) i));
            }
            final var frame = ok(DataFrame.rows(rows)).filter("id >= 0");
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), ok(frame.head()).column("id").value().orElseThrow().values());
            assertEquals(List.of(3L, 4L, 5L, 6L, 7L), ok(frame.tail()).column("id").value().orElseThrow().values());
        }
    }

    @Nested
    class BoundedCollector7 {

        @Test
        void testExecuteCapsLikeSQLMaxRowsNullOptsOut() {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 5; i++) {
                rows.add(row("a", (long) i));
            }
            final var frame = ok(DataFrame.rows(rows)).select(List.of("a"));
            failsWith(frame.execute(ScanOptions.builder().maxRows(2L).build(), EngineOptions.defaults()), Kind.LIMIT);
            assertEquals(5, ok(frame.execute(ScanOptions.builder().maxRows(null).build(), EngineOptions.defaults()))
                    .size());
        }
    }

    @Nested
    class ExecutionPolicyReachesNestedPlans {

        @Test
        void testAnEngineOptionsReachesTheBlockingOperators() {
            // maxOutputRows is enforced by the operators themselves, so it takes effect only if the options reach them.
            // It holds a join's pairs past one for each row: two keys of 50 rows a side give 4,900.
            final var left = new ArrayList<Map<String, Object>>();
            final var right = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 100; i++) {
                left.add(row("id", (long) (i % 2), "l", "x" + i));
                right.add(row("id", (long) (i % 2), "r", "x" + i));
            }
            failsWith(ok(DataFrame.rows(left)).join(ok(DataFrame.rows(right)), "id").execute(ScanOptions.defaults(),
                    EngineOptions.builder().maxOutputRows(10L).build()), Kind.LIMIT);
        }

        @Test
        void testAMemoryBudgetReachesThePlanThroughEveryCopy() {
            // The options are copied for a spill session and again for the intermediate byte cap; the sample charges
            // its input to the budget.
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 100; i++) {
                rows.add(row("id", (long) i, "l", "x" + i));
            }
            final var sampled = ok(DataFrame.rows(rows)).sample(1.0);
            failsWith(sampled.execute(ScanOptions.defaults(), EngineOptions.builder().memory(10L).strict(true)
                    .build()), Kind.LIMIT, "memory budget");
            assertEquals(100, ok(sampled.execute()).size());
        }
    }

    @Nested
    class TerminalOperationsReportFailuresAsErr {

        private final DataFrame bad = ok(DataFrame.rows(List.of(row("id", 1L)))).filter("nope > 1");

        @Test
        void testExecute() {
            failsWith(bad.execute(), Kind.INVALID);
        }

        @Test
        void testToList() {
            failsWith(bad.rows(), Kind.INVALID);
        }

        @Test
        void testToJsonString() {
            failsWith(bad.json(), Kind.INVALID);
        }

        @Test
        void testHead() {
            failsWith(bad.head(), Kind.INVALID);
        }

        @Test
        void testTail() {
            failsWith(bad.tail(), Kind.INVALID);
        }

        @Test
        void testCount() {
            failsWith(bad.count(), Kind.INVALID);
        }

        @Test
        void testShow() {
            final var out = new StringBuilder();
            failsWith(bad.show(out), Kind.INVALID);
            assertEquals("", out.toString());
        }

        @Test
        void testCache() {
            failsWith(bad.cache(), Kind.INVALID);
        }

        @Test
        void testExecuteStream() {
            try (var batches = bad.stream()) {
                failsWith(batches.toList().getLast(), Kind.INVALID);
            }
        }

        // Print reports as show does.
        @Test
        void testPrint() {
            failsWith(bad.print(), Kind.INVALID);
        }

        @Test
        void testToCsv() {
            failsWith(bad.execute().then(new CSVWriter(CSVOptions.defaults())::text), Kind.INVALID);
        }

        @Test
        void testToJson() {
            failsWith(bad.execute().then(new JSONWriter(JSONOptions.defaults())::text), Kind.INVALID);
        }

        @Test
        void testToJsonLines() {
            failsWith(bad.execute().then(new JSONWriter(JSONOptions.ndjson())::text), Kind.INVALID);
        }
    }

    @Nested
    class DataframeToJson {

        @Test
        void testToJsonEscapesSpecialCharactersAndRoundTrips() {
            final var row = new LinkedHashMap<String, Object>();
            row.put("plain", "hello");
            row.put("quote", "a\"b");
            row.put("backslash", "c\\d");
            row.put("newline", "e\nf");
            row.put("tab", "g\th");
            final var json = ok(ok(DataFrame.rows(List.of(row))).json());
            // Must be parseable and equal to the original values.
            final var decoded = (List<?>) ok(JSON.parse(json));
            assertEquals(1, decoded.size());
            assertEquals(row, decoded.getFirst());
        }

        @Test
        void testToJsonHandlesAKeyContainingAQuote() {
            final var decoded = (List<?>) ok(JSON.parse(ok(ok(DataFrame.rows(List.of(row("we\"ird", 1L)))).json())));
            assertEquals(1L, ((Map<?, ?>) decoded.getFirst()).get("we\"ird"));
        }

        @Test
        void testToJsonAndTheWriterWriteValuesAsCASTText() {
            final var schema = new Schema(List.of(Field.of("d", DataType.DATE), Field.decimal("x", 10, 2),
                    Field.of("f", DataType.FLOAT64), Field.of("g", DataType.FLOAT64)));
            final var values = new LinkedHashMap<String, Object>();
            values.put("d", Instant.parse("2024-01-02T00:00:00Z"));
            values.put("x", BigInteger.valueOf(150));
            values.put("f", Double.NaN);
            values.put("g", Double.POSITIVE_INFINITY);
            final var table = ok(Table.rows("t", List.of(values), schema));
            // A decimal is an exact JSON number.
            final var expected = "[{\"d\":\"2024-01-02\",\"x\":1.50,\"f\":null,\"g\":null}]";
            assertEquals(expected, ok(DataFrame.of(table).json()));
            assertEquals(expected, ok(new JSONWriter(JSONOptions.defaults()).text(table)));
            assertEquals("{\"d\":\"2024-01-02\",\"x\":1.50,\"f\":null,\"g\":null}",
                    ok(new JSONWriter(JSONOptions.ndjson()).text(table)));
        }

        // The encoding is JSONWriter's, as RFC 8259 holds them (an exact number, null, the CAST text of a date, time
        // or timestamp).
        @Test
        void testEachTypeIsWrittenAsStandardJSON() {
            final Table table;
            try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
                table = ok(engine.execute("SELECT 1 AS i, 2.5 AS f, "
                        + "CAST('NaN' AS DOUBLE) AS n, CAST('-Infinity' AS DOUBLE) AS inf, 'a\"b' AS s, TRUE AS b, "
                        + "NULL AS z, CAST('2024-01-02' AS DATE) AS d, "
                        + "CAST('2024-01-02 03:04:05.123456' AS TIMESTAMP) AS ts, "
                        + "CAST('2024-01-02 03:04:05' AS TIMESTAMP) AS ts2, CAST('03:04:05.5' AS TIME) AS t, "
                        + "CAST('13:00:00' AS TIME) AS t2, CAST(12.5 AS DECIMAL(10,3)) AS dec, 1e20 AS big, "
                        + "100.0 AS h"));
            }
            assertEquals("[{\"i\":1,\"f\":2.5,\"n\":null,\"inf\":null,\"s\":\"a\\\"b\",\"b\":true,"
                    + "\"z\":null,\"d\":\"2024-01-02\",\"ts\":\"2024-01-02 03:04:05.123456\","
                    + "\"ts2\":\"2024-01-02 03:04:05\",\"t\":\"03:04:05.5\",\"t2\":\"13:00:00\","
                    + "\"dec\":12.500,\"big\":100000000000000000000.0,\"h\":100.0}]",
                    ok(DataFrame.of(table).json()));
        }

        // Bytes as their CAST text, lists as arrays and maps as objects.
        @Test
        void testBytesListsAndMapsAreWritten() {
            final var values = new ArrayList<Object>();
            values.add(1L);
            values.add(2.5);
            values.add(null);
            final var row = new LinkedHashMap<String, Object>();
            row.put("bin", new byte[]{97, (byte) 255});
            row.put("l", values);
            row.put("m", Map.of("k", "v"));
            // A list of an integer and a decimal is a list of decimals, written at their scale as DuckDB writes them.
            assertEquals("[{\"bin\":\"a\\\\xFF\",\"l\":[1.0,2.5,null],\"m\":{\"k\":\"v\"}}]",
                    ok(ok(DataFrame.rows(List.of(row))).json()));
        }

        // JSON object keys are strings, so a map's keys are written as strings.
        @Test
        void testAMapWithNonStringKeysIsAnObjectWithStringKeys() {
            final var row = new LinkedHashMap<String, Object>();
            row.put("m", Map.of(1L, "a"));
            assertEquals("[{\"m\":{\"1\":\"a\"}}]", ok(ok(DataFrame.rows(List.of(row))).json()));
        }
    }

    @Nested
    class Count {

        // Count streams the plan and sums its batches, under no result cap.
        @Test
        void testCountSumsTheBatchesUnderNoCap() {
            assertEquals(3L, ok(people().count()));
            assertEquals(2L, ok(people().filter("age > 30").count()));
            assertEquals(0L, ok(people().filter("age > 100").count()));
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 3000; i++) {
                rows.add(row("id", (long) i));
            }
            assertEquals(3000L, ok(ok(DataFrame.rows(rows)).count()));
            assertEquals(2999L, ok(ok(DataFrame.rows(rows)).filter("id > 0").count()));
        }
    }

    // Commit outcomes, the partition cap and the export caps

    @Nested
    class ShowPrintCache {

        // The reference show(2) of people(), less the newline its print adds.
        private static final String DESCRIBED = """
                Table: dataframe
                Rows: 2, Columns: 4
                Memory: 0.00 MB

                Schema:
                  dept: string?
                  name: string?
                  salary: int64?
                  age: int64?

                Preview (first 2 rows):
                  {dept: eng, name: A, salary: 100, age: 30}
                  {dept: eng, name: B, salary: 120, age: 40}
                  ... more rows
                """;

        // Show appends the description of the limited frame, and says more rows follow (it reads one row past the
        // limit to know).
        @Test
        void testShowAppendsTheDescription() {
            final var out = new StringBuilder("before\n");
            ok(people().show(2, out));
            assertEquals("before\n" + DESCRIBED, out.toString());
        }

        // Print returns what show appends.
        @Test
        void testPrintReturnsTheDescription() {
            assertEquals(DESCRIBED, ok(people().print(2)));
            assertEquals(ok(people().limit(20).execute()).describe(20), ok(people().print()));
        }

        // An empty result is described without a schema or preview.
        @Test
        void testAnEmptyResultIsDescribedWithoutAPreview() {
            assertEquals("Table: dataframe\nRows: 0, Columns: 4\nMemory: 0.00 MB\n",
                    ok(people().filter("age > 100").print()));
        }

        // A failed append is an Err of kind IO.
        @Test
        void testAFailedAppendIsIO() {
            final Appendable broken = new Appendable() {
                @Override
                public Appendable append(final CharSequence text) throws IOException {
                    throw new IOException("disk full");
                }

                @Override
                public Appendable append(final CharSequence text, final int start, final int end) throws IOException {
                    throw new IOException("disk full");
                }

                @Override
                public Appendable append(final char character) throws IOException {
                    throw new IOException("disk full");
                }
            };
            assertTrue(failsWith(people().show(broken), Kind.IO).message().contains("disk full"));
        }

        // A null output is a precondition.
        @Test
        void testANullOutputThrows() {
            assertThrows(NullPointerException.class, () -> people().show(2, null));
        }

        // Cache runs the operations and gives a frame over the result, with none pending.
        @Test
        void testCacheGivesAFrameOverTheResult() {
            final var cached = ok(people().filter("age > 30").cache());
            final var table = ok(cached.execute());
            assertEquals(List.of("B", "C"), names(table));
            // With no operations pending, the frame returns its table.
            assertSame(table, ok(cached.execute()));
        }
    }

    @Nested
    class TheCommitOutcomeTaxonomyIsPublic {

        @Test
        void testConflictAndIndeterminateAreKindValuesACallerCanMatch() {
            // A commit's outcome is its Result; a caller tells a definitely-failed commit from an unknown one by kind.
            final Function<ErrorDetails, String> handle = error -> switch (error.kind()) {
                case CONFLICT -> "retry";
                case INDETERMINATE -> "inspect";
                default -> "fail";
            };
            assertEquals("retry", handle.apply(new ErrorDetails(Kind.CONFLICT, "lost")));
            assertEquals("inspect", handle.apply(new ErrorDetails(Kind.INDETERMINATE, "unknown")));
        }
    }

    @Nested
    class PartitionExplosionIsCappedInTheGrouping {

        @Test
        void testSplitByKeysWithinTheCapYieldsAllPartitions() {
            final var parts = new ArrayList<Table.Partition>();
            ok(ints("t", "k", List.of(0L, 1L, 0L, 1L)).split(List.of("k"), 5)).forEach(parts::add);
            assertEquals(2, parts.size());
        }
    }

    @Nested
    class ExportRegistrationAPIsCapMaterialization {

        private SQLEngine engine;

        @BeforeEach
        void setup() {
            engine = ok(SQLEngine.open(EngineOptions.defaults()));
            ok(engine.register("b", ints("b", "n", LongStream.range(0, 10).boxed().toList())));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        @Test
        void testToCsvOverTheCapFailsLoudNullOptsOut() {
            final var capped = ScanOptions.builder().maxRows(3L).build();
            final var frame = ok(engine.sql("SELECT * FROM b"));
            final var writer = new CSVWriter(CSVOptions.defaults());
            failsWith(frame.execute(capped, EngineOptions.defaults()).then(writer::text), Kind.LIMIT);
            final var none = ScanOptions.builder().maxRows(null).build();
            final var text = ok(frame.execute(none, EngineOptions.defaults()).then(writer::text));
            assertEquals(11, text.trim().split("\n").length); // header + 10
        }

        @Test
        void testToJsonOverTheCapFailsLoud() {
            final var capped = ScanOptions.builder().maxRows(3L).build();
            failsWith(ok(engine.sql("SELECT * FROM b")).execute(capped, EngineOptions.defaults())
                    .then(new JSONWriter(JSONOptions.defaults())::text), Kind.LIMIT);
        }
    }
}
