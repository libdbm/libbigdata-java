package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the CSV reader's compliance with RFC 4180.
 */
class RFC4180Tests {

    private static final Logger LOGGER = LoggerFactory.getLogger(RFC4180Tests.class);

    @TempDir
    private Path directory;

    private static List<String> names(final Table table) {
        return table.schema().fields().stream().map(field -> field.name()).toList();
    }

    private Table read(final String name, final byte[] content, final CSVOptions options) throws IOException {
        final var path = directory.resolve(name);
        Files.write(path, content);
        return new CSVReader(options).read(new LocalStorage(), Location.file(path.toString()), ScanOptions.defaults())
                .value();
    }

    private Table read(final String name, final String content, final CSVOptions options) throws IOException {
        return read(name, content.getBytes(StandardCharsets.UTF_8), options);
    }

    private Table read(final String name, final String content) throws IOException {
        return read(name, content, CSVOptions.defaults());
    }

    private Table read(final String name, final byte[] content) throws IOException {
        return read(name, content, CSVOptions.defaults());
    }

    @Test
    void testRule1RecordsSeparatedByCRLF() throws IOException {
        final var table = read("crlf.csv", "Name,Age\r\nAlice,30\r\nBob,25\r\n".getBytes(StandardCharsets.US_ASCII));

        assertEquals(2, table.size());
        final var rows = table.rows();
        assertEquals("Alice", rows.getFirst().get("Name"));
        assertEquals("Bob", rows.get(1).get("Name"));
    }

    @Test
    void testRule2LastFieldNotFollowedByComma() throws IOException {
        final var table = read("no_trailing_comma.csv", "Name,Age,City\nAlice,30,NYC\nBob,25,LA");

        assertEquals(3, table.width());
        final var rows = table.rows();
        assertEquals("NYC", rows.getFirst().get("City"));
        assertEquals("LA", rows.get(1).get("City"));
    }

    @Test
    void testRule3OptionalHeaderLine() throws IOException {
        final var table = read("with_header.csv", "Name,Age\nAlice,30\nBob,25");

        assertEquals(List.of("Name", "Age"), names(table));
        assertEquals(2, table.size());
    }

    @Test
    void testRule4SpacesArePartOfFieldNotTrimmedByDefault() throws IOException {
        final var table = read("spaces.csv", "Name,Description\n Alice , Has spaces \nBob,No extra spaces",
                CSVOptions.builder().trim(false).build());

        final var rows = table.rows();
        assertEquals(" Alice ", rows.getFirst().get("Name"));
        assertEquals(" Has spaces ", rows.getFirst().get("Description"));
        assertEquals("Bob", rows.get(1).get("Name"));
    }

    @Test
    void testRule5FieldsMayBeEnclosedInDoubleQuotes() throws IOException {
        final var table = read("quoted.csv", """
                Name,Age,City
                "Alice",30,"New York"
                Bob,25,LA
                "Charlie","35","San Francisco\"""");

        final var rows = table.rows();
        assertEquals("Alice", rows.getFirst().get("Name"));
        assertEquals("New York", rows.getFirst().get("City"));
        assertEquals("Bob", rows.get(1).get("Name"));
        assertEquals("Charlie", rows.get(2).get("Name"));
        assertEquals(35L, rows.get(2).get("Age"));
    }

    @Test
    void testRule6LineBreaksWithinQuotedFields() throws IOException {
        final var table = read("multiline.csv", """
                Name,Address,Age
                "Alice","123 Main St
                Apt 4B
                NYC",30
                "Bob","456 Oak Rd",25""");

        final var rows = table.rows();
        assertEquals(2, table.size());
        assertEquals("Alice", rows.getFirst().get("Name"));
        assertEquals("123 Main St\nApt 4B\nNYC", rows.getFirst().get("Address"));
        assertEquals(30L, rows.getFirst().get("Age"));
        assertEquals("Bob", rows.get(1).get("Name"));
        assertEquals("456 Oak Rd", rows.get(1).get("Address"));
    }

    @Test
    void testRule7DoubleQuotesEscapedByDoubling() throws IOException {
        final var table = read("escaped_quotes.csv", """
                Name,Quote
                "Alice","She said ""Hello"" to me"
                "Bob","Uses 6"" nails"
                "Charlie","No quotes here\"""");

        final var rows = table.rows();
        assertEquals("She said \"Hello\" to me", rows.getFirst().get("Quote"));
        assertEquals("Uses 6\" nails", rows.get(1).get("Quote"));
        assertEquals("No quotes here", rows.get(2).get("Quote"));
    }

    @Test
    void testCommasWithinQuotedFields() throws IOException {
        final var table = read("comma_in_field.csv", """
                Name,Amount,Description
                "Smith, John","1,234.56","Payment for Jan, Feb, Mar"
                Alice,567.89,No commas here""");

        final var rows = table.rows();
        assertEquals("Smith, John", rows.getFirst().get("Name"));
        assertEquals("1,234.56", rows.getFirst().get("Amount"));
        assertEquals("Payment for Jan, Feb, Mar", rows.getFirst().get("Description"));
        assertEquals("Alice", rows.get(1).get("Name"));
    }

    @Test
    void testEmptyFields() throws IOException {
        final var table = read("empty.csv", """
                Name,Middle,Last
                Alice,,Smith
                ,Bob,Jones
                Carol,Ann,""");

        // An empty field is NULL, as DuckDB and PostgreSQL read it.
        final var rows = table.rows();
        assertNull(rows.getFirst().get("Middle"));
        assertNull(rows.get(1).get("Name"));
        assertNull(rows.get(2).get("Last"));
    }

    @Test
    void testQuotedEmptyFields() throws IOException {
        final var table = read("quoted_empty.csv", """
                Name,Value
                "","text"
                "Alice",""
                "",\"\"""");

        final var rows = table.rows();
        assertEquals("", rows.getFirst().get("Name"));
        assertEquals("text", rows.getFirst().get("Value"));
        assertEquals("", rows.get(1).get("Value"));
        assertEquals("", rows.get(2).get("Name"));
        assertEquals("", rows.get(2).get("Value"));
    }

    @Test
    void testMixedLFAndCRLFLineEndingsLenientParsing() throws IOException {
        final var table = read("mixed_endings.csv",
                "Name,Age\nAlice,30\r\nBob,25\nCharlie,35\r\n".getBytes(StandardCharsets.US_ASCII));

        assertEquals(3, table.size());
        final var rows = table.rows();
        assertEquals("Alice", rows.getFirst().get("Name"));
        assertEquals("Bob", rows.get(1).get("Name"));
        assertEquals("Charlie", rows.get(2).get("Name"));
    }

    @Test
    void testTripleQuotesRFC4180Interpretation() throws IOException {
        final var table = read("triple_quotes.csv", """
                ID,Name,Value
                \"""ABC123\""","John",100
                \"""DEF456\""",\"""Jane Smith\""",200""");

        final var rows = table.rows();
        assertEquals("\"ABC123\"", rows.getFirst().get("ID"));
        assertEquals("John", rows.getFirst().get("Name"));
        assertEquals("\"DEF456\"", rows.get(1).get("ID"));
        assertEquals("\"Jane Smith\"", rows.get(1).get("Name"));
    }

    @Test
    void testComplexRealWorldExample() throws IOException {
        final var table = read("complex.csv", """
                Year,Make,Model,Description,Price
                1997,Ford,E350,"ac, abs, moon",3000.00
                1999,Chevy,"Venture ""Extended Edition\""","",4900.00
                1999,Chevy,"Venture ""Extended Edition, Very Large\""",,5000.00
                1996,Jeep,Grand Cherokee,"MUST SELL! air, moon roof, loaded",4799.00""");

        assertEquals(4, table.size());

        final var rows = table.rows();

        assertEquals(1997L, rows.getFirst().get("Year"));
        assertEquals("Ford", rows.getFirst().get("Make"));
        assertEquals("E350", rows.getFirst().get("Model"));
        assertEquals("ac, abs, moon", rows.getFirst().get("Description"));
        assertEquals(3000.00, rows.getFirst().get("Price"));

        assertEquals("Venture \"Extended Edition\"", rows.get(1).get("Model"));
        assertEquals("", rows.get(1).get("Description"));

        assertEquals("Venture \"Extended Edition, Very Large\"", rows.get(2).get("Model"));
        assertEquals(5000.00, rows.get(2).get("Price"));

        final var description = (String) rows.get(3).get("Description");
        assertTrue(description.contains("MUST SELL!"));
        assertTrue(description.contains("air, moon roof, loaded"));
    }

    @Test
    @Tag("perf")
    void testPerformanceLargeFileWithQuotedFields() throws IOException {
        final var buffer = new StringBuilder();

        buffer.append("ID,Name,Description,Value\n");

        for (var i = 0; i < 10000; i++) {
            if (i % 3 == 0) {
                buffer.append("\"ID-").append(i).append("\",\"Name, ").append(i)
                        .append("\",\"Description with, commas\",").append(i).append('\n');
            } else if (i % 3 == 1) {
                buffer.append("\"ID-").append(i).append("\",\"Name \"\"").append(i)
                        .append("\"\"\",\"Has \"\"quotes\"\" inside\",").append(i).append('\n');
            } else {
                buffer.append("ID-").append(i).append(",Name-").append(i).append(",Description-").append(i)
                        .append(',').append(i).append('\n');
            }
        }

        final var start = System.nanoTime();
        final var table = read("large_quoted.csv", buffer.toString());
        final var elapsed = Math.max(1, (System.nanoTime() - start) / 1_000_000);

        LOGGER.info("Performance for 10K rows with quotes: {}ms, {} rows/sec", elapsed, 10000 * 1000 / elapsed);

        assertEquals(10000, table.size());

        final var rows = table.rows();
        assertEquals("Name, 0", rows.getFirst().get("Name"));
        assertEquals("Name \"1\"", rows.get(1).get("Name"));
        assertEquals("Name-2", rows.get(2).get("Name"));
    }
}
