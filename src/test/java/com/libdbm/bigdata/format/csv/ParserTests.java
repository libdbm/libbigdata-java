package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests record splitting and field parsing through {@link CSVReader#read(String, ScanOptions)}: quotes, escapes,
 * comments, widths and caps. Every column is read as a string, so these test the parser alone.
 */
class ParserTests {

    private static CSVOptions.Builder strings() {
        return CSVOptions.builder().infer(false);
    }

    private static Table read(final CSVOptions options, final String text) {
        return new CSVReader(options).read(text, ScanOptions.defaults()).value();
    }

    private static Table read(final String text) {
        return read(strings().build(), text);
    }

    private static List<Object> column(final Table table, final String name) {
        final var column = table.column(name).value().orElseThrow();
        final var values = new ArrayList<Object>();
        for (var i = 0; i < table.size(); i++) {
            values.add(column.value(i));
        }
        return values;
    }

    private static List<String> names(final Table table) {
        return table.schema().fields().stream().map(Field::name).toList();
    }

    private static Kind failure(final CSVOptions options, final String text) {
        return new CSVReader(options).read(text, ScanOptions.defaults()).error().kind();
    }

    @Test
    void testFieldsAreSplitOnTheDelimiterUnderTheHeader() {
        final var table = read("a,b,c\n1,2,3\n4,5,6");
        assertEquals(List.of("a", "b", "c"), names(table));
        assertEquals(List.of("1", "4"), column(table, "a"));
        assertEquals(List.of("3", "6"), column(table, "c"));
    }

    @Test
    void testRecordsEndAtLFCRLFOrCR() {
        assertEquals(List.of("1", "3", "5"), column(read("a,b\n1,2\r\n3,4\r5,6"), "a"));
    }

    @Test
    void testATrailingDelimiterIsANullField() {
        assertEquals(Collections.singletonList((Object) null), column(read("a,b\n1,"), "b"));
    }

    @Test
    void testAnEmptyFieldAndANullTokenAreNull() {
        // An empty field is NULL, as DuckDB and PostgreSQL read it.
        final var table = read(CSVOptions.builder().nulls(Set.of("", "NULL")).build(), "a,b,c,d\n,NULL,\"NULL\",\"\"");
        assertEquals(Collections.singletonList((Object) null), column(table, "a"));
        assertEquals(Collections.singletonList((Object) null), column(table, "b"));
        // A quoted null token is text.
        assertEquals(List.of("NULL"), column(table, "c"));
        // A quoted empty field is an empty string, as in PostgreSQL.
        assertEquals(List.of(""), column(table, "d"));
    }

    @Test
    void testAQuotedFieldHoldsDelimitersDoubledQuotesAndNewlines() {
        final var table = read("a,b\n\"x,y\",\"say \"\"hi\"\" now\"\n\"line1\nline2\",\"z\"");
        assertEquals(2, table.size());
        assertEquals(List.of("x,y", "line1\nline2"), column(table, "a"));
        assertEquals(List.of("say \"hi\" now", "z"), column(table, "b"));
    }

    @Test
    void testALineBreakInsideAQuotedFieldIsKeptAsWritten() {
        assertEquals(List.of("one\r\ntwo"), column(read("a\n\"one\r\ntwo\""), "a"));
    }

    // bare quotes in unquoted fields

    @Test
    void testAnOddBareQuoteDoesNotSwallowTheNextRow() {
        final var table = read("a,b\nx,5\" nails\ny,6\" screws\n");
        assertEquals(2, table.size());
        assertEquals(List.of("5\" nails", "6\" screws"), column(table, "b"));
    }

    @Test
    void testASingleRowEndingInABareQuoteParses() {
        assertEquals(List.of("5\" nails"), column(read("a,b\nx,5\" nails\n"), "b"));
    }

    @Test
    void testAnEvenNumberOfBareQuotesParses() {
        assertEquals(List.of("5\" 6\" nails"), column(read("a,b\nx,5\" 6\" nails\n"), "b"));
    }

    @Test
    void testAQuotedFieldAfterABareQuoteFieldStillParses() {
        final var table = read("a,b,c\nx,5\" nails,\"a,b\"\n");
        assertEquals(List.of("5\" nails"), column(table, "b"));
        assertEquals(List.of("a,b"), column(table, "c"));
    }

    @Test
    void testAGenuinelyUnterminatedQuotedFieldIsCorrupt() {
        final var error = new CSVReader(strings().build()).read("a,b\nx,\"never closed\n", ScanOptions.defaults())
                .error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertEquals("Unterminated quoted field starting at line 2", error.message());
    }

    // strict quotes

    @Test
    void testStrictModeFailsOnTextAfterAClosingQuote() {
        assertEquals(Kind.CORRUPT, failure(strings().strict(true).build(), "c\n\"abc\"x"));
    }

    @Test
    void testLenientModeParsesTheQuotedContentAndEndsTheRecord() {
        assertEquals(List.of("abc"), column(read(strings().strict(false).build(), "c\n\"abc\"x"), "c"));
    }

    // custom escape

    @Test
    void testABackslashEscapeInsideQuotes() {
        assertEquals(List.of("x\"y"), column(read(strings().escape("\\").build(), "a\n\"x\\\"y\""), "a"));
    }

    // allowVariableFields (row width)

    @Test
    void testARaggedRowIsRejectedByDefault() {
        final var error = new CSVReader(strings().build()).read("a,b,c\n1,2,3\n4,5", ScanOptions.defaults()).error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertTrue(error.message().startsWith("CSV row has 2 fields, expected 3"), error.message());
    }

    @Test
    void testRaggedRowsArePermittedAndNullPadded() {
        final var table = read(strings().ragged(true).build(), "a,b,c\n1,2,3\n4,5");
        assertEquals(2, table.size());
        assertEquals(Arrays.asList("3", null), column(table, "c"));
    }

    // caps

    @Test
    void testAGiantUnquotedCellIsCorrupt() {
        final var options = strings().maxRecordBytes(1000).build();
        assertEquals(Kind.CORRUPT, failure(options, "h\n" + "x".repeat(5000) + "\n"));
    }

    @Test
    void testAnUnclosedQuoteFailsOnceItPassesTheRecordCap() {
        final var body = new StringBuilder("a,b\n\"oops,start");
        for (var i = 0; i < 20000; i++) {
            body.append("\nx").append(i).append(",y").append(i);
        }
        final var error = new CSVReader(strings().maxRecordBytes(1024).build()).read(body.toString(),
                ScanOptions.defaults()).error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertTrue(error.message().contains("exceeds maxRecordBytes (1024)"), error.message());
    }

    // control: comments, blank lines, skipRows, trimming, headers

    @Test
    void testCommentAndBlankLinesAreSkipped() {
        final var table = read(strings().comment("#").build(), "# preamble\na,b\n\n1,2\n# note\n3,4\n");
        assertEquals(List.of("1", "3"), column(table, "a"));
    }

    @Test
    void testABlankLineIsAnAllNullRowWhenNotSkipped() {
        final var table = read(strings().skipBlank(false).build(), "a,b\n1,2\n\n3,4");
        assertEquals(Arrays.asList("1", null, "3"), column(table, "a"));
    }

    @Test
    void testSkipRowsDropsPreambleBeforeTheHeader() {
        final var table = read(strings().skipRows(2).build(), "junk1\njunk2\na,b\n1,2\n3,4");
        assertEquals(List.of("a", "b"), names(table));
        assertEquals(List.of("1", "3"), column(table, "a"));
    }

    @Test
    void testTrimmingTrimsUnquotedAndQuotedFields() {
        final var table = read(strings().trim(true).build(), "a,b\n  x  ,\" y \"");
        assertEquals(List.of("x"), column(table, "a"));
        assertEquals(List.of("y"), column(table, "b"));
        assertEquals(List.of(" x "), column(read("a\n x "), "a"));
    }

    @Test
    void testColumnNamesNameAHeaderlessFile() {
        final var table = read(strings().header(false).names(List.of("x", "y")).build(), "1,2\n3,4");
        assertEquals(List.of("x", "y"), names(table));
        assertEquals(List.of("1", "3"), column(table, "x"));
    }

    @Test
    void testAHeaderlessFileGetsGeneratedNames() {
        assertEquals(List.of("column0", "column1"), names(read(strings().header(false).build(), "1,2")));
    }

    @Test
    void testColumnNamesOfTheWrongCountAreInvalid() {
        assertEquals(Kind.INVALID, failure(strings().header(false).names(List.of("x")).build(), "1,2"));
    }

    @Test
    void testAnEmptyHeaderNameIsGenerated() {
        assertEquals(List.of("a", "column1"), names(read("a,\n1,2")));
    }

    @Test
    void testAnotherDelimiterAndQuote() {
        final var table = read(strings().delimiter(";").quote("'").build(), "a;b\n'x;y';2");
        assertEquals(List.of("x;y"), column(table, "a"));
    }

    @Test
    void testACustomLineTerminatorSplitsRecords() {
        final var table = read(strings().terminator("|").build(), "a,b|1,2|3,4");
        assertEquals(List.of("1", "3"), column(table, "a"));
    }

    // empty input and the selection

    @Test
    void testAnEmptyTextIsAnEmptyTable() {
        final var table = read("");
        assertEquals(0, table.size());
        assertEquals(List.of(), table.schema().fields());
    }

    @Test
    void testAHeaderOnlyTextHasTheColumnsAndNoRows() {
        final var table = read("a,b\n");
        assertEquals(0, table.size());
        assertEquals(List.of("a", "b"), names(table));
    }

    @Test
    void testTheLimitAndMaxRowsCapTheRows() {
        final var reader = new CSVReader(strings().build());
        assertEquals(2, reader.read("a\n1\n2\n3", ScanOptions.builder().limit(2).build()).value().size());
        assertEquals(2, read(strings().maxRows(2L).build(), "a\n1\n2\n3\n4").size());
    }

    @Test
    void testTheSelectedColumnsAreReadInTheirOrder() {
        final var table = new CSVReader(strings().build()).read("a,b,c\n1,2,3",
                ScanOptions.builder().projection(List.of("c", "a")).build()).value();
        assertEquals(List.of("c", "a"), names(table));
        assertEquals(List.of("3"), column(table, "c"));
    }

    @Test
    void testAnUnknownSelectedColumnIsInvalid() {
        final var error = new CSVReader(strings().build()).read("a,b\n1,2",
                ScanOptions.builder().projection(List.of("z")).build()).error();
        assertEquals(Kind.INVALID, error.kind());
        assertEquals("Unknown column(s) in selection: z", error.message());
    }

    @Test
    void testTheByteCapsApply() {
        final var reader = new CSVReader(strings().build());
        final var text = reader.read("a\n1\n2", ScanOptions.builder().maxBytes(3L).build()).error();
        assertEquals(Kind.LIMIT, text.kind());
        // The text itself is past the cap, before it is parsed.
        assertEquals("CSV exceeds maxBytes=3; pass ScanOptions.builder().maxBytes(null) to allow it", text.message());
        assertEquals(Kind.LIMIT, reader.read("a\n1\n2", ScanOptions.builder().maxRows(1L).build()).error().kind());
    }

    @Test
    void testAnInvalidOptionIsAnErrWhenRead() {
        // The read is an Err of INVALID.
        failsWith(new CSVReader(strings().delimiter("||").build()).read("a\n1", ScanOptions.defaults()), Kind.INVALID,
                "CSVOptions.delimiter must be exactly one character (got \"||\")");
    }
}
