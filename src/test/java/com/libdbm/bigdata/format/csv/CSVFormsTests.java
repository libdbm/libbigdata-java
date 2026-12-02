package com.libdbm.bigdata.format.csv;

import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.ScanOptions;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * The CSV reader's record forms: a repeated header name is renamed as DuckDB renames it, spaces and tabs after a
 * closing quote are passed over, and a record holds at most {@link CSVOptions#maxColumns} fields.
 */
class CSVFormsTests {

    private static String line(final int fields) {
        return String.join(",", Collections.nCopies(fields, "x"));
    }

    @Test
    void testACSVHeaderWithARepeatedNameReadsRenamed() {
        final var table = ok(new CSVReader(CSVOptions.defaults()).read("a,a,a_1,A\n1,2,3,4\n",
                ScanOptions.defaults()));
        assertEquals(List.of(Map.of("a", 1L, "a_1", 2L, "a_1_1", 3L, "A_2", 4L)), table.rows());
        assertEquals(List.of("a", "a_1", "a_1_1", "A_2"), table.schema().names());
    }

    @Test
    void testCSVPassesOverSpacesAfterAClosingQuote() {
        final var table = ok(new CSVReader(CSVOptions.defaults()).read("a,b\n\"x\" ,y\n\"p\"\t,q\n",
                ScanOptions.defaults()));
        assertEquals(List.of(Map.of("a", "x", "b", "y"), Map.of("a", "p", "b", "q")), table.rows());
    }

    @Test
    void testTheDefaultCapHolds2048Fields() {
        final var reader = new CSVReader(CSVOptions.defaults());
        assertEquals(2048, ok(reader.read(line(2048) + "\n", ScanOptions.defaults())).schema().fields().size());
        final var error = failsWith(reader.read(line(2049) + "\n", ScanOptions.defaults()), Kind.LIMIT);
        assertTrue(error.message().contains("2048 fields"), error.message());
    }

    @Test
    void testATrailingDelimiterCountsAsAField() {
        final var options = CSVOptions.builder().maxColumns(3).build();
        assertEquals(1, ok(new CSVReader(options).read("a,b,c\n1,2,3\n", ScanOptions.defaults())).size());
        failsWith(new CSVReader(options).read("a,b,c,\n", ScanOptions.defaults()), Kind.LIMIT);
    }

    @Test
    void testADataRecordPastTheCapFailsToo() {
        failsWith(new CSVReader(CSVOptions.builder().maxColumns(3).build()).read("a,b,c\n1,2,3,4,5\n",
                ScanOptions.defaults()), Kind.LIMIT);
        // Past the inference sample, on the unquoted fast path, a ragged row is held to the cap as well.
        failsWith(new CSVReader(CSVOptions.builder().maxColumns(3).ragged(true).sample(2).build()).read(
                        "a,b,c\n1,2,3\n1,2,3\n1,2,3\n1,2,3,4,5,6,7,8,9,10\n", ScanOptions.defaults()), Kind.LIMIT,
                "more than the 3 fields");
    }
}
