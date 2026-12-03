package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests reading CSV files through a storage: typed values, options, caps, and reader failures reported as an Err.
 */
class CSVFileTests {

    private static final int SIZE = 10000;
    @RegisterExtension
    final Stores stores = new Stores();
    @TempDir
    private Path directory;

    private static Result<Table, ErrorDetails> attempt(final CSVOptions options, final Location location) {
        return attempt(options, location, ScanOptions.defaults());
    }

    private static Result<Table, ErrorDetails> attempt(final CSVOptions options, final Location location,
            final ScanOptions scan) {
        return new CSVReader(options).read(new LocalStorage(), location, scan);
    }

    private static Table read(final CSVOptions options, final Location location) {
        return attempt(options, location).value();
    }

    private static Table read(final Location location) {
        return read(CSVOptions.defaults(), location);
    }

    private static List<Result<Table, ErrorDetails>> stream(final CSVOptions options, final Storage storage,
            final Location location, final int size, final ScanOptions scan) {
        try (var batches = new CSVReader(options).batches(storage, location, size, scan)) {
            return batches.toList();
        }
    }

    private static List<Result<Table, ErrorDetails>> stream(final CSVOptions options, final Location location,
            final int size) {
        return stream(options, new LocalStorage(), location, size, ScanOptions.defaults());
    }

    /**
     * The batches, each of which must be Ok.
     */
    private static List<Table> batches(final CSVOptions options, final Location location, final int size,
            final ScanOptions scan) {
        return stream(options, new LocalStorage(), location, size, scan).stream().map(Result::value).toList();
    }

    private static List<Table> batches(final Location location, final int size) {
        return batches(CSVOptions.defaults(), location, size, ScanOptions.defaults());
    }

    private static List<Object> column(final Table table, final String name) {
        final var column = table.column(name).value().orElseThrow();
        final var values = new ArrayList<Object>();
        for (var i = 0; i < table.size(); i++) {
            values.add(column.value(i));
        }
        return values;
    }

    private static List<Object> column(final List<Table> tables, final String name) {
        final var values = new ArrayList<Object>();
        for (final var table : tables) {
            values.addAll(column(table, name));
        }
        return values;
    }

    private static List<String> text(final Table table, final String name) {
        final var values = new ArrayList<String>();
        for (var i = 0; i < table.size(); i++) {
            final var value = table.row(i).get(name);
            values.add(value == null ? null : value.toString());
        }
        return values;
    }

    private static DataType type(final Table table, final String name) {
        return table.schema().field(name).orElseThrow().type();
    }

    private static String schema(final Table table) {
        return table.schema().fields().stream().map(field -> field.name() + ":" + field.type().label())
                .collect(Collectors.joining(","));
    }

    private static List<Object> list(final Object... values) {
        return Arrays.asList(values);
    }

    private static List<Object> longs(final int start, final int end) {
        return LongStream.range(start, end).boxed().map(value -> (Object) value).toList();
    }

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new HashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static void same(final List<Outcome> results, final String schema, final List<Map<String, Object>> rows) {
        final var names = List.of("readString", "readFile", "readBatches");
        for (var i = 0; i < results.size(); i++) {
            assertEquals(schema, results.get(i).schema(), names.get(i));
            assertEquals(rows, results.get(i).rows(), names.get(i));
        }
    }

    // every read path agrees

    private static String wide(final int at) {
        final var buffer = new StringBuilder("v\n");
        for (var i = 0; i < 130; i++) {
            buffer.append(i == at ? "3000000000" : "1").append('\n');
        }
        return buffer.toString();
    }

    private Location write(final String name, final String content) throws IOException {
        return write(name, content.getBytes(StandardCharsets.UTF_8));
    }

    private Location write(final String name, final byte[] content) throws IOException {
        final var path = directory.resolve(name);
        Files.write(path, content);
        return Location.file(path.toString());
    }

    /**
     * {@code content} read as text, as a file and in batches, each as (schema, rows).
     */
    private List<Outcome> paths(final String content, final CSVOptions options) throws IOException {
        final var location = write("in.csv", content);
        final var reader = new CSVReader(options);
        final var text = reader.read(content, ScanOptions.defaults()).value();
        final var file = reader.read(new LocalStorage(), location, ScanOptions.defaults()).value();
        final var batches = batches(options, location, SIZE, ScanOptions.defaults());
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var batch : batches) {
            rows.addAll(batch.rows());
        }
        return List.of(new Outcome(schema(text), text.rows()), new Outcome(schema(file), file.rows()),
                new Outcome(batches.isEmpty() ? "" : schema(batches.getFirst()), rows));
    }

    private List<Outcome> paths(final String content) throws IOException {
        return paths(content, CSVOptions.defaults());
    }

    @Test
    void testACommentLineBeforeTheHeader() throws IOException {
        same(paths("# exported\na,b\n1,2\n", CSVOptions.builder().comment("#").build()), "a:int64,b:int64",
                List.of(row("a", 1L, "b", 2L)));
    }

    @Test
    void testABlankLineBeforeTheHeader() throws IOException {
        same(paths("\na,b\n1,2\n"), "a:int64,b:int64", List.of(row("a", 1L, "b", 2L)));
    }

    @Test
    void testCarriageReturnLineEndings() throws IOException {
        same(paths("a,b\r1,2\r3,4\r"), "a:int64,b:int64", List.of(row("a", 1L, "b", 2L), row("a", 3L, "b", 4L)));
    }

    @Test
    void testAHeaderOnlyFileKeepsItsColumns() throws IOException {
        same(paths("a,b\n"), "a:string,b:string", List.of());
    }

    @Test
    void testAnEmptyHeaderCellGetsOneNameEverywhere() throws IOException {
        same(paths("a,,c\n1,2,3\n"), "a:int64,column1:int64,c:int64",
                List.of(row("a", 1L, "column1", 2L, "c", 3L)));
    }

    @Test
    void testACRLFInsideAQuotedFieldIsKept() throws IOException {
        same(paths("a,b\r\n\"x\r\ny\",2\r\n"), "a:string,b:int64", List.of(row("a", "x\r\ny", "b", 2L)));
    }

    // reading & writing > CSV Reading Tests

    @Test
    void testMaxRowsCountsDataRowsNotTheHeader() {
        final var text = new CSVReader(CSVOptions.defaults())
                .read("a\n1\n2\n", ScanOptions.builder().maxRows(2L).build()).value();
        assertEquals(2, text.size());
    }

    @Test
    void testReadsBasicCSVFile() throws IOException {
        final var table = read(write("basic.csv", """
                id,name,age
                1,Alice,30
                2,Bob,25
                3,Charlie,35"""));

        assertEquals(3, table.size());
        assertEquals(3, table.width());
        assertEquals(List.of("id", "name", "age"), table.schema().fields().stream().map(field -> field.name())
                .toList());

        final var rows = table.rows();
        assertEquals(Map.of("id", 1L, "name", "Alice", "age", 30L), rows.getFirst());
        assertEquals(Map.of("id", 2L, "name", "Bob", "age", 25L), rows.get(1));
        assertEquals(Map.of("id", 3L, "name", "Charlie", "age", 35L), rows.get(2));
    }

    @Test
    void testHandlesCSVWithCustomDelimiter() throws IOException {
        final var table = read(CSVOptions.builder().delimiter("|").build(), write("pipe_delimited.csv", """
                id|name|value
                1|Item A|100.5
                2|Item B|200.75"""));

        assertEquals(2, table.size());
        final var rows = table.rows();
        assertEquals("Item A", rows.getFirst().get("name"));
        assertEquals(200.75, rows.get(1).get("value"));
    }

    @Test
    void testHandlesCSVWithQuotesAndCommas() throws IOException {
        final var table = read(write("quoted.csv", """
                name,description,notes
                "John Doe","A person, with comma","Simple note"
                "Jane Smith","Another ""quoted"" value","Has ""quotes"" in notes"
                "Bob, Jr.","Name with, comma","Also has, comma here\""""));

        final var rows = table.rows();
        assertEquals("A person, with comma", rows.getFirst().get("description"));
        assertEquals("Bob, Jr.", rows.get(2).get("name"));
        assertEquals("Also has, comma here", rows.get(2).get("notes"));

        assertEquals("Another \"quoted\" value", rows.get(1).get("description"));
        assertEquals("Has \"quotes\" in notes", rows.get(1).get("notes"));
    }

    @Test
    void testHandlesEmptyValuesAndNulls() throws IOException {
        final var options = CSVOptions.builder().nulls(Set.of("", "NULL", "null", "NA", "N/A", "n/a", "NaN", "nan"))
                .build();
        final var table = read(options, write("nulls.csv", """
                id,name,value
                1,Alice,100
                2,,200
                3,Charlie,
                4,David,0"""));

        final var rows = table.rows();
        assertNull(rows.get(1).get("name"));
        assertNull(rows.get(2).get("value"));
        assertEquals(0L, rows.get(3).get("value"));
    }

    @Test
    void testInfersDataTypesCorrectly() throws IOException {
        final var table = read(write("types.csv", """
                int_col,float_col,bool_col,string_col
                42,3.14,true,hello
                100,2.718,false,world
                -5,0.0,true,test"""));

        final var fields = table.schema().fields();
        assertEquals(DataType.INT64, fields.getFirst().type());
        assertEquals(DataType.FLOAT64, fields.get(1).type());
        assertEquals(DataType.BOOLEAN, fields.get(2).type());
        assertEquals(DataType.STRING, fields.get(3).type());
    }

    @Test
    void testHandlesLargeCSVFile() throws IOException {
        final var buffer = new StringBuilder("id,value\n");
        for (var i = 0; i < 10000; i++) {
            buffer.append(i).append(',').append(i * 2.5).append('\n');
        }

        final var table = read(write("large.csv", buffer.toString()));

        assertEquals(10000, table.size());
        final var rows = table.rows();
        assertEquals(0L, rows.getFirst().get("id"));
        assertEquals(24997.5, rows.get(9999).get("value"));
    }

    @Test
    void testHandlesRFC4180QuoteEscapingCorrectly() throws IOException {
        final var table = read(CSVOptions.builder().nulls(Set.of("")).build(), write("rfc4180_quotes.csv", """
                text,description
                "Simple text","No special chars"
                "He said ""Hello"" to me","Double quotes escaped by doubling"
                \"""Already quoted\""","Triple quotes: outer are field delimiters, inner doubled become single"
                "","Empty quoted field"
                ,"Empty unquoted field\""""));

        final var rows = table.rows();

        assertEquals("Simple text", rows.getFirst().get("text"));

        assertEquals("He said \"Hello\" to me", rows.get(1).get("text"));
        assertEquals("Double quotes escaped by doubling", rows.get(1).get("description"));

        assertEquals("\"Already quoted\"", rows.get(2).get("text"));

        assertEquals("", rows.get(3).get("text"));

        assertNull(rows.get(4).get("text"));
    }

    @Test
    void testHandlesCSVWithoutHeader() throws IOException {
        final var table = read(CSVOptions.builder().header(false).build(), write("no_header.csv", """
                1,Alice,30
                2,Bob,25
                3,Charlie,35"""));

        assertEquals(3, table.size());
        assertEquals(List.of("column0", "column1", "column2"), table.schema().fields().stream()
                .map(field -> field.name()).toList());

        final var rows = table.rows();
        assertEquals(1L, rows.getFirst().get("column0"));
        assertEquals("Alice", rows.getFirst().get("column1"));
    }

    @Test
    void testParsesAValidMultilineQuotedField() throws IOException {
        final var table = read(write("multiline.csv", "id,note\n1,\"line one\nline two\"\n2,plain"));
        final var rows = table.rows();
        assertEquals("line one\nline two", rows.getFirst().get("note"));
        assertEquals("plain", rows.get(1).get("note"));
    }

    @Test
    void testThrowsALineNumberedErrorOnAnUnterminatedQuote() throws IOException {
        final var error = attempt(CSVOptions.defaults(), write("unterminated.csv",
                "id,note\n1,\"oops never closed\n2,more")).error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertTrue(error.message().contains("line 2"), error.message());
    }

    // mixed integer/float columns infer a lossless decimal

    @Test
    void testStreamingReadAlsoRejectsAnUnterminatedQuote() throws IOException {
        final var results = stream(CSVOptions.defaults(), write("unterminated_stream.csv",
                "id,note\n1,\"oops never closed\n2,more"), SIZE);
        assertEquals(Kind.CORRUPT, results.getLast().error().kind());
    }

    @Test
    void testALargeIntMixedWithAFloatIsNotRounded() throws IOException {
        final var table = read(write("t.csv", "v\n9007199254740993\n0.5\n"));
        assertEquals(DataType.DECIMAL, type(table, "v"));
        assertEquals(List.of("9007199254740993.0", "0.5"), text(table, "v"));
    }

    @Test
    void testTheDecimalScaleComesFromTheData() throws IOException {
        final var table = read(write("t.csv", "v\n1\n2.25\n"));
        final var field = table.schema().field("v").orElseThrow();
        assertEquals(DataType.DECIMAL, field.type());
        assertEquals(2, field.scale());
        assertEquals(List.of("1.00", "2.25"), text(table, "v"));
    }

    @Test
    void testAnAllIntegerColumnStaysAnInt() throws IOException {
        assertEquals(DataType.INT64, type(read(write("t.csv", "v\n1\n2\n")), "v"));
    }

    @Test
    void testAnAllFloatColumnStaysFloat64() throws IOException {
        assertEquals(DataType.FLOAT64, type(read(write("t.csv", "v\n1.5\n2.25\n")), "v"));
    }

    @Test
    void testANonFiniteValueKeepsTheColumnFloat64() throws IOException {
        assertEquals(DataType.FLOAT64, type(read(write("t.csv", "v\n1\nInfinity\n")), "v"));
    }

    // mixed integer/float columns infer a lossless decimal > eager paths keep the decimal scale

    @Test
    void testNullsArePreserved() throws IOException {
        // Only an empty field is null by default, so the test names NULL as a token.
        final var table = read(CSVOptions.builder().nulls(Set.of("", "NULL")).build(),
                write("t.csv", "v\n1\nNULL\n2.5\n"));
        assertNull(table.row(1).get("v"));
        assertEquals(Arrays.asList("1.0", null, "2.5"), text(table, "v"));
    }

    // typeInferenceSampleSize is honoured

    @Test
    void testReadFileWithACustomLineTerminatorEagerPath() throws IOException {
        final var table = read(CSVOptions.builder().terminator(";").build(), write("rs.csv", "v;1;2.25"));
        assertEquals(DataType.DECIMAL, type(table, "v"));
        assertEquals(2, table.schema().field("v").orElseThrow().scale());
        assertEquals(List.of("1.00", "2.25"), text(table, "v"));
    }

    @Test
    void testAWideIntPastRow100WidensTheColumn() throws IOException {
        final var table = read(write("t.csv", wide(129)));
        assertEquals(DataType.INT64, type(table, "v"));
        assertEquals(3000000000L, column(table, "v").get(129));
    }

    @Test
    void testAFloatPastRow100IsSeen() throws IOException {
        final var buffer = new StringBuilder("v\n");
        for (var i = 0; i < 130; i++) {
            buffer.append(i == 129 ? "0.5" : "1").append('\n');
        }
        assertEquals(DataType.DECIMAL, type(read(write("t.csv", buffer.toString())), "v"));
    }

    @Test
    void testASmallerSampleSizeIsRespectedAsABound() throws IOException {
        final var body = "v\n" + String.join("\n", Collections.nCopies(20, "1")) + "\n0.5\n";
        assertFalse(attempt(CSVOptions.builder().sample(10).build(), write("t.csv", body)).ok());
    }

    @Test
    void testAColumnFullInTheSampleButEmptyLaterReadsNullNotCrash() throws IOException {
        final var table = read(CSVOptions.builder().sample(2).build(), write("t.csv", "n,other\n1,a\n2,b\n,c"));
        assertTrue(table.schema().field("n").orElseThrow().nullable());
        assertEquals(list(1L, 2L, null), column(table, "n"));
    }

    // eager and streaming agree

    @Test
    void testReadFileAndReadBatchesGiveIdenticalSchemaAndRows() throws IOException {
        final var body = IntStream.range(0, 50).mapToObj(i -> i + "," + (i * 2)).collect(Collectors.joining("\n"));
        final var location = write("d.csv", "id,v\n" + body + "\n");
        final var eager = read(location);
        final var batched = new ArrayList<Map<String, Object>>();
        String shape = null;
        for (final var batch : batches(location, 7)) {
            if (shape == null) {
                shape = schema(batch);
            }
            batched.addAll(batch.rows());
        }
        assertEquals(schema(eager), shape);
        assertEquals(eager.rows(), batched);
    }

    // streaming

    @Test
    void testStreamsAllRowsInBoundedBatchesWithAStableSchema() throws IOException {
        final var body = IntStream.range(0, 250).mapToObj(i -> i + ",name_" + i + "," + (i * 1.5))
                .collect(Collectors.joining("\n"));
        final var tables = batches(write("d.csv", "id,name,score\n" + body), 100);
        assertEquals(3, tables.size());

        assertEquals(List.of(100, 100, 50), tables.stream().map(Table::size).toList());

        final var schemas = new HashSet<String>();
        for (final var table : tables) {
            schemas.add(schema(table));
        }
        assertEquals(1, schemas.size(), "schema must be identical across batches");

        assertEquals(DataType.INT64, type(tables.getFirst(), "id"));

        assertEquals(longs(0, 250), column(tables, "id"));
    }

    @Test
    void testALargeValueBeyondTheSampleDoesNotOverflowInt64() throws IOException {
        final var rows = IntStream.range(0, 50).mapToObj(Integer::toString).collect(Collectors.toList());
        rows.add("9000000000");
        final var tables = batches(write("big.csv", "v\n" + String.join("\n", rows)), 16);
        final var values = column(tables, "v");
        assertEquals(9000000000L, values.getLast());
        assertTrue(tables.stream().allMatch(table -> type(table, "v") == DataType.INT64));
    }

    @Test
    void testFilterAndLimitAreHonoredAcrossBatches() throws IOException {
        final var body = IntStream.range(0, 100).mapToObj(i -> i + "," + (i % 2)).collect(Collectors.joining("\n"));
        final var location = write("f.csv", "id,grp\n" + body);

        final var filtered = column(batches(CSVOptions.defaults(), location, 30,
                ScanOptions.builder().filter(RowFilter.compare("grp", FilterOp.EQ, 1L)).build()), "id");
        assertTrue(filtered.stream().allMatch(id -> (Long) id % 2 == 1));
        assertEquals(50, filtered.size());

        final var limited = column(batches(CSVOptions.defaults(), location, 30,
                ScanOptions.builder().limit(25).build()), "id");
        assertEquals(25, limited.size());
    }

    @Test
    void testQuotedFieldsSpanningNewlinesStayOneRecord() throws IOException {
        final var table = batches(write("q.csv", "id,note\n1,\"line one\nline two\"\n2,plain"), 10).getFirst();
        assertEquals(2, table.size());
        assertEquals("line one\nline two", column(table, "note").getFirst());
    }

    @Test
    void testMatchesWholeFileReadCsvOnValues() throws IOException {
        final var body = IntStream.range(0, 120).mapToObj(i -> i + ",v" + i).collect(Collectors.joining("\n"));
        final var location = write("m.csv", "id,name\n" + body);

        final var whole = read(location);
        final var streamed = column(batches(location, 50), "name");
        assertEquals(column(whole, "name"), streamed);
    }

    // CSV record cap covers unquoted lines

    @Test
    void testAGiantUnquotedCellThrowsInsteadOfOOM() throws IOException {
        final var location = write("big.csv", "h\n" + "x".repeat(5000) + "\n");
        final var results = stream(CSVOptions.builder().maxRecordBytes(1000).build(), location, SIZE);
        assertEquals(Kind.CORRUPT, results.getLast().error().kind());
    }

    // reader filter

    private Table filter(final String content, final RowFilter filter) throws IOException {
        return attempt(CSVOptions.defaults(), write("f.csv", content), ScanOptions.builder().filter(filter).build())
                .value();
    }

    @Test
    void testAnUnknownColumnThrowsInsteadOfReturningNothing() throws IOException {
        final var error = attempt(CSVOptions.defaults(), write("f.csv", "id,name\n1,a\n2,b\n"),
                ScanOptions.builder().filter(RowFilter.compare("nope", FilterOp.EQ, 1L)).build()).error();
        assertEquals(Kind.INVALID, error.kind());
        assertTrue(error.message().contains("nope") && error.message().contains("id"), error.message());
    }

    @Test
    void testAKnownColumnStillFilters() throws IOException {
        final var table = filter("id,name\n1,a\n2,b\n3,c\n", RowFilter.compare("id", FilterOp.GT, 1L));
        assertEquals(list(2L, 3L), column(table, "id"));
    }

    @Test
    void testAnInt64LiteralKeepsItsPrecision() throws IOException {
        final var table = filter("id\n9223372036854775807\n9223372036854775806\n",
                RowFilter.compare("id", FilterOp.EQ, 9223372036854775807L));
        assertEquals(list(9223372036854775807L), column(table, "id"));
    }

    @Test
    void testANonBooleanCellMatchesNeitherTrueNorFalse() throws IOException {
        final var content = "flag\ntrue\nfalse\nbanana\n";
        assertEquals(1, filter(content, RowFilter.compare("flag", FilterOp.EQ, true)).size());
        assertEquals(1, filter(content, RowFilter.compare("flag", FilterOp.EQ, false)).size());
    }

    @Test
    void testAnUnparseableNumericCellMatchesNothing() throws IOException {
        assertEquals(2, filter("id\n1\nx\n3\n", RowFilter.compare("id", FilterOp.GT, 0L)).size());
    }

    // CSV unclosed-quote cap

    private Location unclosed(final int lines) throws IOException {
        final var body = new ArrayList<String>(List.of("a,b", "\"oops,start"));
        for (var i = 0; i < lines; i++) {
            body.add("x" + i + ",y" + i);
        }
        return write("bad.csv", String.join("\n", body));
    }

    @Test
    void testEagerReadFileThrowsBeforeBufferingTheWholeFile() throws IOException {
        final var location = unclosed(20000);
        assertEquals(Kind.CORRUPT, attempt(CSVOptions.builder().maxRecordBytes(1024).build(), location).error()
                .kind());
    }

    @Test
    void testStreamingReadBatchesThrowsPromptlyOnTheUnclosedQuote() throws IOException {
        final var location = unclosed(20000);
        final var results = stream(CSVOptions.builder().maxRecordBytes(1024).build(), location, SIZE);
        assertEquals(Kind.CORRUPT, results.getLast().error().kind());
    }

    // CSV through Storage

    private Store store(final String name) {
        return new Store(stores.storage(name), stores.root(name));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testACustomLineTerminatorReadsTheWholeObject(final String name) throws IOException {
        final var store = store(name);
        final var location = store.at("t.csv");
        assertTrue(store.storage().publish(location, "a;b|1;2|3;4".getBytes(StandardCharsets.US_ASCII)).ok());
        final var table = new CSVReader(CSVOptions.builder().delimiter(";").terminator("|").build())
                .read(store.storage(), location, ScanOptions.defaults()).value();
        assertEquals(list(2L, 4L), column(table, "b"));
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testAMissingObjectIsMissing(final String name) {
        final var store = store(name);
        final var location = store.at("none.csv");
        assertEquals(Kind.MISSING, new CSVReader(CSVOptions.defaults())
                .read(store.storage(), location, ScanOptions.defaults()).error().kind());
        final var results = stream(CSVOptions.defaults(), store.storage(), location, SIZE, ScanOptions.defaults());
        assertEquals(Kind.MISSING, results.getFirst().error().kind());
    }

    @Test
    void testAMissingPathIsKindMissingForEveryReader() {
        final var none = Location.file(directory.resolve("none.csv").toString());
        assertEquals(Kind.MISSING, attempt(CSVOptions.defaults(), none).error().kind(), "CsvReader");
    }

    @Test
    void testACorruptFileIsKindCorrupt() throws IOException {
        final var csv = write("bad.csv", "a\n\"open");
        assertEquals(Kind.CORRUPT, attempt(CSVOptions.defaults(), csv).error().kind());
    }

    // reader boundaries report failures as Err

    @Test
    void testAnOverCapReadIsKindLimit() throws IOException {
        final var csv = write("big.csv", "a\n1\n2\n3\n");
        assertEquals(Kind.LIMIT, attempt(CSVOptions.defaults(), csv, ScanOptions.builder().maxRows(1L).build())
                .error().kind());
    }

    private record Outcome(String schema, List<Map<String, Object>> rows) {
    }

    private record Store(Storage storage, Location root) {

        Location at(final String name) {
            return root.child(name).value();
        }
    }
}
