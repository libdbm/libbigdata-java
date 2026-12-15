package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.ParquetFormat;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Mount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The {@code read_csv} options, DuckDB 1.5.5's names mapped onto {@code CSVOptions}; each expectation is DuckDB's
 * answer on the same file.
 */
class ReadCSVTests {

    @TempDir
    Path directory;
    private SQLEngine engine;

    @BeforeEach
    void setup() throws IOException {
        write("semi.csv", "a;b\n1;x\n");
        write("single.csv", "a,b\n1,'x,y'\n");
        write("escaped.csv", "a,b\n1,\"x\\\"y\"\n");
        write("crlf.csv", "a,b\r\n1,x\r\n2,y\r\n");
        write("bare.csv", "1,x\n2,y\n");
        write("nulls.csv", "a,b\n1,NA\n2,-\n3,z\n");
        write("empty.csv", "a,b\n1,\n2,NA\n");
        write("skip.csv", "junk line\na,b\n1,x\n");
        write("plain.csv", "a,b\n1,x\n2,y\n");
        write("dates.csv", "d\n31/12/2024\n01/02/2023\n");
        write("times.csv", "t\n31/12/2024 10:20:30\n");
        write("comma.csv", "a;b\n1,5;x\n2,25;y\n");
        write("long.csv", "a,b\n1,x\n1234567890,yyyyyyyyyyyyyyyyyyyy\n");
        write("ragged.csv", "a,b,c\n1,x\n2,y,z\n");
        write("comment.csv", "# note\na,b\n1,x\n# more\n2,y\n");
        engine = ok(SQLEngine.open(EngineOptions.builder().mounts(List.of(new Mount(new LocalStorage(),
                Location.file(directory.toAbsolutePath().toString())))).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private void write(final String name, final String text) throws IOException {
        Files.writeString(directory.resolve(name), text);
    }

    private Table table(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<List<Object>> rows(final String sql) {
        return table(sql).rows().stream().map(row -> (List<Object>) new ArrayList<>(row.values())).toList();
    }

    private static List<DataType> types(final Table table) {
        return table.schema().fields().stream().map(field -> field.type()).toList();
    }

    // Sniffing, from Dart's read_csv_test.dart: each answer is DuckDB 1.5.5's on the same file.

    @Test
    void testAPlainPathSniffs() throws IOException {
        write("sniff_semi.csv", "a;b;c\n1;x;2.5\n2;y;3.5\n");
        write("sniff_numbers.csv", "1,2\n3,4\n5,6\n");
        final var semi = table("SELECT * FROM 'sniff_semi.csv'");
        assertEquals(List.of("a", "b", "c"), semi.schema().names());
        assertEquals(2, semi.size());
        final var numbers = table("SELECT * FROM 'sniff_numbers.csv'");
        assertEquals(List.of("column0", "column1"), numbers.schema().names());
        assertEquals(3, numbers.size());
    }

    @Test
    void testAGlobAndADirectorySniffTheirFirstFile() throws IOException {
        Files.createDirectory(directory.resolve("d"));
        write("d/a.csv", "a;b\n1;x\n");
        write("d/b.csv", "a;b\n2;y\n");
        assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM 'd/*.csv' ORDER BY a"));
        assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM 'd' ORDER BY a"));
    }

    private void sniffed() throws IOException {
        write("sniff_semi.csv", "a;b;c\n1;x;2.5\n2;y;3.5\n");
        write("sniff_numbers.csv", "1,2\n3,4\n5,6\n");
        write("sniff_single.csv", "a,b\n1,'x,y'\n2,'z'\n");
    }

    @Test
    void testReadCsvSniffs() throws IOException {
        sniffed();
        for (final var name : List.of("read_csv", "read_csv_auto")) {
            assertEquals(List.of("a", "b", "c"), table("SELECT * FROM " + name + "('sniff_semi.csv')").schema()
                    .names());
        }
    }

    @Test
    void testAutoDetectFalseReadsAsBefore() throws IOException {
        sniffed();
        // DuckDB refuses auto_detect = false without columns; this reads with the options given.
        assertEquals(List.of("a;b;c"), table("SELECT * FROM read_csv('sniff_semi.csv', auto_detect = false)")
                .schema().names());
        final var numbers = table("SELECT * FROM read_csv('sniff_numbers.csv', auto_detect = false)");
        assertEquals(List.of("1", "2"), numbers.schema().names());
        assertEquals(2, numbers.size());
    }

    @Test
    void testEachFixedHintFixesItsDimensionOnly() throws IOException {
        sniffed();
        assertEquals(List.of("a;b;c"), table("SELECT * FROM read_csv('sniff_semi.csv', delim = ',')").schema()
                .names());
        assertEquals(List.of("1", "2"), table("SELECT * FROM read_csv('sniff_numbers.csv', header = true)")
                .schema().names());
        // The delimiter is still detected under a fixed header.
        assertEquals(List.of("column0", "column1", "column2"), table(
                "SELECT * FROM read_csv('sniff_semi.csv', header = false)").schema().names());
        // A fixed quote: the comma then splits a row into three, so the file is one column, as DuckDB reads it.
        assertEquals(List.of("a,b"), table("SELECT * FROM read_csv('sniff_single.csv', quote = '\"')").schema()
                .names());
        assertEquals(List.of(List.of(1L, "x,y"), List.of(2L, "z")), rows(
                "SELECT * FROM read_csv('sniff_single.csv', escape = '\\') ORDER BY a"));
        // A fixed escape: a doubled quote no longer quotes, so the file reads with no quote.
        write("doubled.csv", "a,b\n1,\"x\"\"y\"\n2,z\n");
        assertEquals(List.of(List.of(1L, "x\"y"), List.of(2L, "z")), rows(
                "SELECT * FROM read_csv('doubled.csv') ORDER BY a"));
        assertEquals(List.of(List.of(1L, "\"x\"\"y\""), List.of(2L, "z")), rows(
                "SELECT * FROM read_csv('doubled.csv', escape = '\\') ORDER BY a"));
    }

    @Test
    void testEveryFileOfAGlobReadsWithItsFirstFilesDialect() throws IOException {
        Files.createDirectory(directory.resolve("e"));
        write("e/a.csv", "a;b\n1;x\n");
        write("e/b.csv", "a;b\n2;'y'\n");
        // Alone, b.csv quotes with '; under a.csv's dialect it has no quote.
        assertEquals(List.of(List.of(2L, "y")), rows("SELECT * FROM 'e/b.csv'"));
        // The files are read in parallel; whichever opens first, the listing's first is sniffed.
        for (var round = 0; round < 20; round++) {
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "'y'")), rows("SELECT * FROM 'e/*.csv' ORDER BY a"));
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "'y'")), rows(
                    "SELECT * FROM read_csv('e/*.csv') ORDER BY a"));
            // A list's first path is sniffed: b.csv's quote then reads a.csv too.
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows(
                    "SELECT * FROM read_csv(['e/b.csv', 'e/a.csv']) ORDER BY a"));
        }
    }

    @Test
    void testAnEngineThatReadsNoCSVStillReadsNone() throws IOException {
        sniffed();
        try (var parquet = ok(SQLEngine.open(EngineOptions.builder().formats(Formats.of(List.of(
                new ParquetFormat()))).mounts(List.of(new Mount(new LocalStorage(),
                        Location.file(directory
                                .toAbsolutePath().toString()))))
                .build()))) {
            failsWith(parquet.execute("SELECT * FROM 'sniff_semi.csv'"), Kind.UNSUPPORTED,
                    "Unsupported file extension: .csv");
        }
    }

    @Test
    void testRegisterAndAttachSniff() throws IOException {
        Files.createDirectory(directory.resolve("t"));
        write("t/semi.csv", "a;b\n1;x\n");
        final var root = directory.toAbsolutePath().toString();
        ok(engine.register("r", Location.file(root + "/t/semi.csv")));
        assertEquals(List.of("a", "b"), table("SELECT * FROM r").schema().names());
        ok(engine.attach(Location.file(root + "/t")));
        assertEquals(List.of(List.of(1L, "x")), rows("SELECT * FROM semi"));
    }

    @Test
    void testDelimAndSep() {
        for (final var option : List.of("delim", "sep")) {
            assertEquals(List.of(List.of(1L, "x")), rows("SELECT * FROM read_csv('semi.csv', " + option + " = ';')"));
        }
    }

    @Test
    void testQuoteAndEscape() {
        assertEquals(List.of(List.of(1L, "x,y")), rows("SELECT * FROM read_csv('single.csv', quote = '''')"));
        assertEquals(List.of(List.of(1L, "x\"y")), rows("SELECT * FROM read_csv('escaped.csv', escape = '\\')"));
    }

    @Test
    void testNewLine() {
        for (final var value : List.of("'\\r\\n'", "'\\n'", "'\\r'")) {
            assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM read_csv('crlf.csv', "
                    + "new_line = " + value + ")"), value);
        }
        failsWith(engine.execute("SELECT * FROM read_csv('crlf.csv', new_line = 'x')"), Kind.INVALID,
                "read_csv: new_line takes");
    }

    @Test
    void testHeader() {
        final var read = table("SELECT * FROM read_csv('bare.csv', header = false)");
        assertEquals(List.of("column0", "column1"), read.schema().names());
        assertEquals(2, read.rows().size());
    }

    @Test
    void testNullstrAndNull() {
        for (final var option : List.of("nullstr", "null")) {
            assertEquals(List.of(Arrays.asList(1L, null), List.of(2L, "-"), List.of(3L, "z")), rows(
                    "SELECT a, b FROM read_csv('nulls.csv', " + option + " = 'NA') ORDER BY a"), option);
        }
        assertEquals(List.of(Arrays.asList(1L, null), Arrays.asList(2L, null), List.of(3L, "z")), rows(
                "SELECT a, b FROM read_csv('nulls.csv', nullstr = ['NA', '-']) ORDER BY a"));
    }

    @Test
    void testSkip() {
        assertEquals(List.of(List.of(1L, "x")), rows("SELECT * FROM read_csv('skip.csv', skip = 1)"));
        failsWith(engine.execute("SELECT * FROM read_csv('skip.csv', skip = -1)"), Kind.INVALID,
                "read_csv: skip takes a count of 0 or more");
    }

    @Test
    void testSampleSize() throws IOException {
        assertEquals(DataType.INT64, types(table("SELECT * FROM read_csv('plain.csv', sample_size = 1)"))
                .getFirst());
        // The sample is the rows given: the fraction on the second row is past it, and read as NULL. DuckDB widens
        // the column on reaching it, as DOUBLE.
        write("frac.csv", "a\n1\n2.5\n");
        assertEquals(List.of(DataType.INT64), types(table("SELECT * FROM read_csv('frac.csv', sample_size = 1, "
                + "ignore_errors = true)")));
        assertEquals(List.of(DataType.DECIMAL), types(table("SELECT * FROM read_csv('frac.csv')")));
        // -1 infers from every row: a fraction past the default sample makes the column DOUBLE.
        write("late.csv", "x\n" + IntStream.range(0, 20480).mapToObj(String::valueOf).collect(Collectors.joining(
                "\n")) + "\n1.25\n");
        final var whole = table("SELECT * FROM read_csv('late.csv', sample_size = -1)");
        // DuckDB types it DOUBLE; Java's inference reads a fraction as DECIMAL.
        assertEquals(List.of(DataType.DECIMAL), types(whole));
        assertEquals(20481, whole.rows().size());
        assertTrue(!engine.execute("SELECT * FROM read_csv('late.csv')").ok());
        failsWith(engine.execute("SELECT * FROM read_csv('plain.csv', sample_size = 0)"), Kind.INVALID,
                "read_csv: sample_size takes a count of rows above 0, or -1");
    }

    @Test
    void testAllVarchar() {
        final var read = table("SELECT * FROM read_csv('plain.csv', all_varchar = true)");
        assertEquals(DataType.STRING, types(read).getFirst());
        assertEquals(List.of(List.of("1"), List.of("2")), rows("SELECT a FROM read_csv('plain.csv', "
                + "all_varchar = true)"));
    }

    @Test
    void testDateformatAndTimestampformat() throws IOException {
        for (final var option : List.of("dateformat", "date_format")) {
            assertEquals(List.of(List.of("2024-12-31"), List.of("2023-02-01")), rows("SELECT CAST(d AS VARCHAR) "
                    + "FROM read_csv('dates.csv', " + option + " = '%d/%m/%Y')"), option);
        }
        for (final var option : List.of("timestampformat", "timestamp_format")) {
            assertEquals(List.of(List.of("2024-12-31 10:20:30")), rows("SELECT CAST(t AS VARCHAR) FROM "
                    + "read_csv('times.csv', " + option + " = '%d/%m/%Y %H:%M:%S')"), option);
        }
        // A letter outside a code is literal.
        write("by.csv", "t\n2024-12-31 by 10:20:30\n");
        assertEquals(List.of(List.of("2024-12-31 10:20:30")), rows("SELECT CAST(t AS VARCHAR) FROM read_csv('by.csv', "
                + "timestampformat = '%Y-%m-%d by %H:%M:%S')"));
        failsWith(engine.execute("SELECT * FROM read_csv('dates.csv', dateformat = '%d %b %Y')"), Kind.UNSUPPORTED,
                "%b");
    }

    @Test
    void testDecimalSeparator() {
        assertEquals(List.of(List.of("1.5", "x"), List.of("2.25", "y")), rows("SELECT CAST(a AS VARCHAR), b FROM "
                + "read_csv('comma.csv', delim = ';', decimal_separator = ',')"));
    }

    @Test
    void testColumns() {
        final var read = table("SELECT * FROM read_csv('plain.csv', columns = {'a': 'INTEGER', 'b': 'VARCHAR'})");
        assertEquals(List.of("a", "b"), read.schema().names());
        assertEquals(List.of(DataType.INT32, DataType.STRING), types(read));
        assertEquals(List.of(List.of("1.00", "x"), List.of("2.00", "y")), rows("SELECT CAST(p AS VARCHAR), q FROM "
                + "read_csv('plain.csv', columns = {'p': 'DECIMAL(5,2)', 'q': 'VARCHAR'})"));
        failsWith(engine.execute("SELECT * FROM read_csv('plain.csv', columns = {'a': 'NOSUCH'})"), Kind.INVALID,
                "read_csv: columns: no type NOSUCH");
    }

    @Test
    void testNamesAndColumnNames() {
        for (final var option : List.of("names", "column_names")) {
            assertEquals(List.of("x", "y"), table("SELECT * FROM read_csv('plain.csv', " + option + " = ['x', 'y'])")
                    .schema().names(), option);
        }
        assertEquals(List.of("x", "b"), table("SELECT * FROM read_csv('plain.csv', names = ['x'])").schema().names());
        assertEquals(List.of("x", "y"), table("SELECT * FROM read_csv('bare.csv', header = false, names = ['x', "
                + "'y'])").schema().names());
        failsWith(engine.execute("SELECT * FROM read_csv('plain.csv', names = ['x', 'y', 'z'])"), Kind.INVALID,
                "column aliases");
    }

    @Test
    void testIgnoreErrors() throws IOException {
        write("bad.csv", "a,b\n1,x\nzz,y\n3,z\n");
        // DuckDB skips the row; CSVOptions.strict(false) reads its cell as NULL.
        final var read = rows("SELECT * FROM read_csv('bad.csv', columns = {'a': 'INTEGER', 'b': 'VARCHAR'}, "
                + "ignore_errors = true)");
        assertEquals(List.of(List.of(1L, "x"), Arrays.asList(null, "y"), List.of(3L, "z")), read);
    }

    @Test
    void testMaxLineSize() {
        for (final var option : List.of("max_line_size", "maximum_line_size")) {
            final var result = engine.execute("SELECT * FROM read_csv('long.csv', " + option + " = 10)");
            assertTrue(!result.ok() && result.error().message().contains("maxRecordBytes"), String.valueOf(result));
            assertEquals(List.of(List.of(1L), List.of(1234567890L)), rows("SELECT a FROM read_csv('long.csv', "
                    + option + " = '100')"), option);
        }
    }

    @Test
    void testNullPadding() {
        assertEquals(List.of(Arrays.asList(1L, "x", null), List.of(2L, "y", "z")), rows("SELECT * FROM "
                + "read_csv('ragged.csv', null_padding = true)"));
    }

    @Test
    void testComment() {
        assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM read_csv('comment.csv', "
                + "comment = '#')"));
    }

    @Test
    void testEncoding() {
        assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM read_csv('plain.csv', "
                + "encoding = 'utf-8')"));
        failsWith(engine.execute("SELECT * FROM read_csv('plain.csv', encoding = 'latin-1')"), Kind.UNSUPPORTED,
                "read_csv: encoding latin-1 is not supported; it reads utf-8");
    }

    @Test
    void testAutoDetectIsTaken() {
        assertEquals(List.of(List.of(1L, "x"), List.of(2L, "y")), rows("SELECT * FROM read_csv('plain.csv', "
                + "auto_detect = true)"));
    }

    @Test
    void testTheOptionsNotTakenAreUnsupported() {
        for (final var option : List.of("compression = 'gzip'", "buffer_size = 100", "parallel = true",
                "store_rejects = true", "rejects_table = 'r'", "rejects_scan = 'r'", "rejects_limit = 1",
                "force_not_null = ['a']", "allow_quoted_nulls = true", "auto_type_candidates = ['BIGINT']",
                "normalize_names = true", "types = ['BIGINT']", "dtypes = ['BIGINT']",
                "column_types = ['BIGINT']")) {
            failsWith(engine.execute("SELECT * FROM read_csv('plain.csv', " + option + ")"), Kind.UNSUPPORTED,
                    "it takes hive_partitioning");
        }
        failsWith(engine.execute("SELECT * FROM read_csv('plain.csv', nosuch = 1)"), Kind.INVALID,
                "no option nosuch");
    }
}
