package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * The string functions, regular expressions, {@code E''} strings, dollar-quoted strings and adjacent string literals.
 */
class StringFunctionsTests {

    private SQLEngine engine;

    /**
     * A row of the table {@code t}, whose department may be NULL.
     */
    private static Map<String, Object> row(final long id, final String dept, final String name) {
        final var out = new HashMap<String, Object>();
        out.put("id", id);
        out.put("dept", dept);
        out.put("name", name);
        return out;
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    /**
     * The one row of {@code SELECT select}.
     */
    private List<Object> row(final String select) {
        final var rows = JoinTests.values(engine, "SELECT " + select);
        assertEquals(1, rows.size(), select);
        return rows.getFirst();
    }

    /**
     * That {@code SELECT select} fails with {@code kind} and a message holding {@code message}.
     */
    private void fails(final String select, final Kind kind, final String message) {
        failsWith(engine.execute("SELECT " + select), kind, message);
    }

    @Test
    void testTRIMLTRIMAndRTRIMOfSpacesOrOfGivenCharacters() {
        assertEquals(List.of("a", 2L, ""), row("TRIM('  a  '), LENGTH(TRIM(E'\\ta ')), TRIM('')"));
        assertEquals(List.of("a", "c"), row("TRIM('xxaxx', 'x'), TRIM('abcba', 'ab')"));
        assertEquals(List.of("a ", " a", "a"), row("LTRIM('  a '), RTRIM(' a  '), LTRIM('xxa', 'x')"));
        assertEquals(List.of("a", "a", "x", "x"),
                row("TRIM(BOTH 'x' FROM 'xax'), TRIM(LEADING 'x' FROM 'xxa'), "
                        + "TRIM(TRAILING FROM 'x  '), TRIM(FROM '  x ')"));
    }

    @Test
    void testSUBSTRINGWithFROMAndFORAndPOSITIONWithIN() {
        assertEquals(List.of("ell", "ello", "he"),
                row("SUBSTRING('hello' FROM 2 FOR 3), SUBSTRING('hello' FROM 2), SUBSTRING('hello' FOR 2)"));
        assertEquals(List.of(3L, 3L, 0L, 1L, 3L),
                row("POSITION('c' IN 'abc'), STRPOS('abc', 'c'), INSTR('abc', 'z'), "
                        + "STRPOS('abc', ''), STRPOS('a😀b', 'b')"));
    }

    @Test
    void testREPLACEPaddingSplittingAndTests() {
        assertEquals(List.of("aXcaXc", "abc", "ba"),
                row("REPLACE('abcabc', 'b', 'X'), REPLACE('abc', '', 'X'), REPLACE('aaa', 'aa', 'b')"));
        assertEquals(List.of("005", "5aba", "hel", "", "éé😀", "ab"),
                row("LPAD('5', 3, '0'), RPAD('5', 4, 'ab'), LPAD('hello', 3, 'x'), "
                        + "LPAD('5', -1, '0'), LPAD('😀', 3, 'é'), LPAD('ab', 2, '')"));
        fails("LPAD('5', 3, '')", Kind.INVALID, "empty");
        assertEquals(List.of("b", "c", "", "a", ""),
                row("SPLIT_PART('a,b,c', ',', 2), SPLIT_PART('a,b,c', ',', -1), "
                        + "SPLIT_PART('a,b,c', ',', 5), SPLIT_PART('a,b,c', '', 1), "
                        + "SPLIT_PART('a,b,c', ',', 0)"));
        assertEquals(Arrays.asList(true, true, true, true, null),
                row("STARTS_WITH('abc', 'a'), CONTAINS('abc', 'bc'), "
                        + "STARTS_WITH('abc', ''), ENDS_WITH('abc', 'bc'), "
                        + "STARTS_WITH(NULL, 'a')"));
    }

    @Test
    void testREVERSEREPEATCONCATWSASCIIAndCHR() {
        assertEquals(List.of("b😀a", "ababab", ""), row("REVERSE('a😀b'), REPEAT('ab', 3), REPEAT('ab', -1)"));
        fails("REPEAT('ab', 100000000)", Kind.LIMIT, "longer than");
        assertEquals(Arrays.asList("a-b", null, "1,2.5"),
                row("CONCAT_WS('-', 'a', NULL, 'b'), CONCAT_WS(NULL, 'a'), CONCAT_WS(',', 1, 2.5)"));
        assertEquals(List.of(65L, 0L, 128512L, "B"), row("ASCII('A'), ASCII(''), ASCII('😀'), CHR(66)"));
        fails("CHR(-1)", Kind.INVALID, "Codepoint");
    }

    @Test
    void testStringFunctionsCountCodePoints() {
        // A supplementary character is one character.
        assertEquals(List.of("a", 4L, "xyxab", "😀😀a", "😀", "a", "😀"),
                row("TRIM('😀a😀', '😀'), STRPOS('😀a😀b', 'b'), LPAD('ab', 5, 'xy'), "
                        + "RPAD('😀', 3, '😀a'), SPLIT_PART('a😀b', '', 2), SUBSTRING('😀ab' FROM 2 FOR 1), "
                        + "CHR(128512)"));
    }

    @Test
    void testStringFunctionsOfNULLAndOfValuesThatAreNotText() {
        // A value that is not text is read in its CAST to VARCHAR form.
        assertEquals(Arrays.asList(null, null, null, null, null, null, null, null, null),
                row("TRIM(NULL, 'x'), TRIM('a', NULL), REPLACE('abc', NULL, 'x'), INSTR(NULL, 'a'), "
                        + "LPAD('ab', NULL, 'x'), REVERSE(NULL), REPEAT('a', NULL), ASCII(NULL), CHR(NULL)"));
        assertEquals(Arrays.asList("", "a", "ab", "213", null, "2024-01-15,1.50,true"),
                row("CONCAT_WS(',', NULL, NULL), CONCAT_WS(',', 'a'), CONCAT_WS('', 'a', 'b'), CONCAT_WS(1, 2, 3), "
                        + "CONCAT_WS(NULL, NULL), CONCAT_WS(',', DATE '2024-01-15', 1.50, TRUE)"));
        assertEquals(List.of("92", "12.5", "1,5", "eurt", "05.21", 49L, true, "A"),
                row("REPLACE(12, 1, 9), TRIM(12.50, '0'), REPLACE(1.5, '.', ','), REVERSE(TRUE), REVERSE(12.50), "
                        + "ASCII(12), STARTS_WITH(1, 1), CHR(CAST(65 AS TINYINT))"));
        assertEquals(List.of("", "", "", "", "", "", true),
                row("SPLIT_PART('', ',', 1), SPLIT_PART('', '', 1), SPLIT_PART('a,b,', ',', 3), "
                        + "SPLIT_PART('a,b,', ',', -1), SPLIT_PART('a,b', ',', -3), REPEAT('', 5), "
                        + "CONTAINS('abc', '')"));
        assertEquals(List.of("BIGINT", "INTEGER", "VARCHAR", "BOOLEAN"),
                row("TYPEOF(STRPOS('a', 'a')), TYPEOF(ASCII('a')), TYPEOF(CHR(65)), TYPEOF(STARTS_WITH('a', 'a'))"));
    }

    @Test
    void testStringFunctionsOverAColumn() {
        // Over a column with a NULL.
        ok(engine.register("t", ok(Table.rows("t", List.of(row(1L, "Eng", "b"), row(3L, "HR", "c"),
                row(4L, null, "d"))))));
        assertEquals(List.of(List.of("Enb", "Eng-b", 0L, "ng", "b", true, false, 69L, "E"),
                        List.of("HRc", "HR-c", 2L, "HR", "ccc", false, false, 72L, ""),
                        Arrays.asList(null, "d", null, null, "dddd", null, null, null, null)),
                JoinTests.values(engine, "SELECT LPAD(name, 3, dept), CONCAT_WS('-', dept, name), STRPOS(dept, 'R'), "
                        + "LTRIM(dept, 'E'), REPEAT(name, id), STARTS_WITH(dept, 'E'), ENDS_WITH(dept, name), "
                        + "ASCII(dept), SPLIT_PART(dept, 'n', id) FROM t ORDER BY id"));
    }

    @Test
    void testTheStandardFormsAreNamedByTheirCalls() {
        // Each column is named by the call its form is read as.
        assertEquals(List.of("LTRIM", "STRPOS", "SUBSTRING", "RTRIM"),
                ok(engine.execute("SELECT TRIM(LEADING 'x' FROM 'xa'), POSITION('a' IN 'a'), "
                        + "SUBSTRING('abc' FROM 2), TRIM(TRAILING FROM 'a ')")).schema().names());
    }

    @Test
    void testStringFunctionErrors() {
        // The messages and kinds.
        fails("LPAD('a', 2.0, 'x')", Kind.INVALID, "LPAD takes an integer for argument 2, not decimal");
        fails("LPAD('a', '2', 'x')", Kind.INVALID, "LPAD takes an integer for argument 2, not string");
        fails("LPAD('a', CAST(3 AS DOUBLE), 'x')", Kind.INVALID, "LPAD takes an integer for argument 2, not float64");
        fails("SPLIT_PART('a,b', ',', 1.5)", Kind.INVALID, "SPLIT_PART takes an integer for argument 3, not decimal");
        fails("REPEAT('a', 2.0)", Kind.INVALID, "REPEAT takes an integer for argument 2, not decimal");
        fails("CHR(65.0)", Kind.INVALID, "CHR takes an integer for argument 1, not decimal");
        fails("CHR('a')", Kind.INVALID, "CHR takes an integer for argument 1, not string");
        fails("SUBSTRING('hello' FROM 2.0)", Kind.INVALID, "SUBSTRING takes an integer for argument 2, not decimal");
        fails("SUBSTRING('hello' FROM 0 FOR -1)", Kind.INVALID, "SUBSTR length must not be negative: -1");
        fails("LPAD('5', 3, '')", Kind.INVALID, "LPAD needs padding, but it is empty");
        fails("CHR(-1)", Kind.INVALID, "Invalid UTF8 Codepoint -1");
        fails("CHR(55296)", Kind.INVALID, "Invalid UTF8 Codepoint 55296");
        fails("CHR(1114112)", Kind.INVALID, "Invalid UTF8 Codepoint 1114112");
        fails("TRIM('a', 'b', 'c')", Kind.INVALID, "TRIM takes 1 to 2 arguments, not 3");
        fails("STRPOS('a')", Kind.INVALID, "STRPOS takes 2 arguments, not 1");
        fails("ASCII('a', 'b')", Kind.INVALID, "ASCII takes 1 argument, not 2");
        fails("CONCAT_WS(',')", Kind.INVALID, "CONCAT_WS takes at least 2 arguments, not 1");
    }

    @Test
    void testTextPastTheLongestIsLIMIT() {
        // REPEAT counts UTF-16 units, as LENGTH does.
        assertEquals(List.of(67108864L, 67108864L),
                row("LENGTH(REPEAT('abcd', 16777216)), LENGTH(LPAD('a', 67108864, 'xy'))"));
        fails("REPEAT('ab', 100000000)", Kind.LIMIT, "REPEAT would make text longer than 67108864 characters");
        fails("REPEAT('😀', 40000000)", Kind.LIMIT, "REPEAT would make text longer than 67108864 characters");
        fails("LPAD('a', 100000000, 'x')", Kind.LIMIT, "LPAD would make text longer than 67108864 characters");
        // A product of the length and the count past int64 is refused.
        fails("REPEAT('abcd', 4611686018427387904)", Kind.LIMIT, "REPEAT would make text longer than");
    }

    @Test
    void testMD5FORMATPRINTFAndSTRINGSPLIT() {
        assertEquals(List.of("0cc175b9c0f1b6a831c399e269772661", "d41d8cd98f00b204e9800998ecf8427e"),
                row("MD5('a'), MD5('')"));
        assertEquals(Arrays.asList("1-2", "ba", "x", "2.5", null, "    a|b    |00042|3.14|ff"),
                row("FORMAT('{}-{}', 1, 2), FORMAT('{1}{0}', 'a', 'b'), FORMAT('x'), "
                        + "FORMAT('{}', 2.5), FORMAT('{}', NULL), "
                        + "FORMAT('{:>5}|{:<5}|{:05}|{:.2f}|{:x}', 'a', 'b', 42, 3.14159, 255)"));
        fails("FORMAT('{} {}', 1)", Kind.INVALID, "out of range");
        assertEquals(List.of("1-a", " 3.14|", "ff %", "00042", "ab  |",
                        "abc|   42|42   |+5|1.234568e+04|0.0001|10|FF|A"),
                row("PRINTF('%d-%s', 1, 'a'), PRINTF('%5.2f|', 3.14159), "
                        + "PRINTF('%x %%', 255), PRINTF('%05d', 42), PRINTF('%-4s|', 'ab'), "
                        + "PRINTF('%.3s|%5d|%-5d|%+d|%e|%g|%o|%X|%c', 'abcdef', 42, 42, 5, "
                        + "12345.678, 0.0001, 8, 255, 65)"));
        fails("PRINTF('%d', 'a')", Kind.INVALID, "type specifier");
        final var split = ok(engine.execute("SELECT STRING_SPLIT('a,,b', ',') AS s, STRING_SPLIT('abc', '') AS c"));
        assertEquals(DataType.LIST, split.schema().fields().getFirst().type());
        assertEquals(List.of(List.of("a", "", "b"), List.of("a", "b", "c")),
                JoinTests.values(engine, "SELECT STRING_SPLIT('a,,b', ',') AS s, STRING_SPLIT('abc', '') AS c")
                        .getFirst());
    }

    @Test
    void testFORMATReadsItsSpecs() {
        // A spec is read by UTF-16 unit, so a supplementary fill is refused.
        assertEquals(List.of("a}b{c}", "aab", "😀x😀", "**ab**", "**ab***", "+5", "000+5", "-0005", "   42",
                        "a    "),
                row("FORMAT('a}b{{c}}', 'a'), FORMAT('{}{0}{}', 'a', 'b'), FORMAT('😀{}😀', 'x'), "
                        + "FORMAT('{:*^6}', 'ab'), FORMAT('{:*^7}', 'ab'), FORMAT('{:+}', 5), FORMAT('{:+05}', 5), "
                        + "FORMAT('{:05}', -5), FORMAT('{:5}', 42), FORMAT('{:5}', 'a')"));
        assertEquals(List.of("3.14", "5", "5.00", "1.234568e+04", "1000000", "1.23457e+08", "1.234e-05", "-101",
                        "FF", "10"),
                row("FORMAT('{:.2}', 3.14159), FORMAT('{:.2}', 5), FORMAT('{:.2f}', 5), FORMAT('{:e}', 12345.678), "
                        + "FORMAT('{:g}', 1000000), FORMAT('{:g}', 123456789), FORMAT('{:g}', 0.00001234), "
                        + "FORMAT('{:b}', -5), FORMAT('{:X}', 255), FORMAT('{:o}', 8)"));
        assertEquals(List.of("-0.00", "3", "0.3", "0.00e+00", "1e+21", "-1.234e-04", "1e+02", "1.23e+03", "    -3.142",
                        "  -5  "),
                row("FORMAT('{:.2f}', -0.001), FORMAT('{:.0f}', 2.5), FORMAT('{:.1f}', 0.25), FORMAT('{:.2e}', 0), "
                        + "FORMAT('{:f}', 1e21), FORMAT('{:.3e}', -0.00012345), FORMAT('{:.0g}', 123), "
                        + "FORMAT('{:.3g}', 1234.5), FORMAT('{:10.3f}', -3.14159), FORMAT('{:^+6}', -5)"));
        assertEquals(List.of("2", "7", "true", "2024-01-15", "  2024-01-15", "abcdef", "1.500"),
                row("FORMAT('{:s}', 2), FORMAT('{:d}', CAST(7 AS TINYINT)), FORMAT('{}', TRUE), "
                        + "FORMAT('{}', DATE '2024-01-15'), FORMAT('{:>12}', DATE '2024-01-15'), "
                        + "FORMAT('{:.3}', 'abcdef'), FORMAT('{:.3}', 1.5)"));
        fails("FORMAT('{', 'a')", Kind.INVALID, "FORMAT: missing } in format");
        fails("FORMAT('{x}', 'a')", Kind.INVALID, "Argument index \"x\" out of range");
        fails("FORMAT('{99999999999999999999}', 'a')", Kind.INVALID,
                "Argument index \"99999999999999999999\" out of range");
        fails("FORMAT('{:😀>5}', 'a')", Kind.INVALID, "FORMAT: invalid spec {:😀>5}");
        fails("FORMAT('{:q}', 2)", Kind.INVALID, "FORMAT: invalid spec {:q}");
        fails("FORMAT(E'{:\\n>5}', 'a')", Kind.INVALID, "FORMAT: invalid spec {:\n>5}");
        assertEquals(List.of("\t\t\t\ta", "-0.00", "-0.0e+00"),
                row("FORMAT(E'{:\\t>5}', 'a'), FORMAT('{:.2f}', CAST(-1 AS DOUBLE) * 0), "
                        + "PRINTF('%.1e', CAST(-1 AS DOUBLE) * 0)"));
        fails("FORMAT('{:d}', 2.0)", Kind.INVALID,
                "Invalid type specifier \"d\" for formatting a value of type decimal");
        fails("FORMAT('{:x}', 'a')", Kind.INVALID,
                "Invalid type specifier \"x\" for formatting a value of type string");
    }

    @Test
    void testPRINTFReadsCsConversions() {
        // A conversion PRINTF does not know is itself.
        assertEquals(List.of("%q % 1", " 5|000 5|+0005|+5   |ff", "1.234568E+04|1.234E-05|1.500000",
                        "😀a|😀|   😀", "+A", "1.000000", "-ff", "1.50"),
                row("PRINTF('%q %5% %d', 1), PRINTF('% d|% 05d|%+05d|%-+5d|%#x', 5, 5, 5, 5, 255), "
                        + "PRINTF('%E|%G|%F', 12345.678, 0.00001234, 1.5), "
                        + "PRINTF('%.2s|%.1s|%5s', '😀a', '😀', '😀'), PRINTF('%+c', 65), PRINTF('%f', 1), "
                        + "PRINTF('%x', -255), PRINTF('%s', 1.50)"));
        assertEquals(List.of("  3.1|1.235e+03|-0003.14|+3|1e-10|1E+20", "3 4", "-10", "😀", "2024-01-15"),
                row("PRINTF('%5.1f|%-8.3e|%08.2f|%+.0f|%g|%G', 3.14159, 1234.5, -3.14159, 2.5, 1e-10, 1e20), "
                        + "PRINTF('%i %u', 3, 4), PRINTF('%o', -8), PRINTF('%c', 128512), "
                        + "PRINTF('%s', DATE '2024-01-15')"));
        assertEquals(Arrays.asList(null, null, null), row("PRINTF('%s %s', 'a', NULL), FORMAT(NULL), PRINTF(NULL)"));
        fails("PRINTF('%d')", Kind.INVALID, "PRINTF: too few arguments for the format");
        fails("PRINTF('%d', 1.0)", Kind.INVALID,
                "Invalid type specifier \"d\" for formatting a value of type decimal");
        fails("PRINTF('%c', 1114112)", Kind.INVALID, "Invalid value: Not in inclusive range 0..1114111: 1114112");
        fails("PRINTF('%c', -1)", Kind.INVALID, "Invalid value: Not in inclusive range 0..1114111: -1");
        fails("PRINTF('%c', 55296)", Kind.INVALID, "unpaired UTF-16 surrogate");
    }

    @Test
    void testFORMATAndPRINTFAnswerTheEdgeCases() {
        // An index that is not a plain non-negative number is out of range.
        fails("FORMAT('{-1}', 'a')", Kind.INVALID, "Argument index \"-1\" out of range");
        fails("FORMAT('{0x0}', 'a')", Kind.INVALID, "Argument index \"0x0\" out of range");
        fails("FORMAT('{ 0 }', 'a')", Kind.INVALID, "Argument index \" 0 \" out of range");
        // The int64 minimum is written with one sign.
        assertEquals(List.of("-8000000000000000"), row("FORMAT('{:x}', -9223372036854775808)"));
        // A precision past 20 digits, and e and g of a value that is not finite, are formatted.
        assertEquals(List.of("0.1000000000000000055511151", "1.00000000000000005551115123e-01"),
                row("PRINTF('%.25f', 0.1), FORMAT('{:.26e}', 0.1)"));
        assertEquals(List.of("Infinity", "NaN", "-INFINITY", "Infinity"),
                row("FORMAT('{:e}', CAST('Infinity' AS DOUBLE)), FORMAT('{:g}', CAST('NaN' AS DOUBLE)), "
                        + "PRINTF('%G', CAST('-Infinity' AS DOUBLE)), FORMAT('{:f}', CAST('Infinity' AS DOUBLE))"));
        // A width past the text limit, or past int64, is refused.
        fails("FORMAT('{:100000000}', 'a')", Kind.LIMIT, "FORMAT would make text longer than 67108864 characters");
        fails("PRINTF('%099999999999999999999d', 1)", Kind.LIMIT,
                "PRINTF would make text longer than 67108864 characters");
        assertEquals(List.of(67108864L), row("LENGTH(PRINTF('%67108864d', 1))"));
    }

    @Test
    void testMD5AndSTRINGSPLITOfNULLAndOfValuesThatAreNotText() {
        // STRING_SPLIT of '' at a delimiter is one empty part. TYPEOF is VARCHAR[], as DuckDB's.
        assertEquals(Arrays.asList("2a02eac39d716a70ecf37579185927b6", null, "a6acbd7fe3dcc4f4328712278f6da218"),
                row("MD5('😀'), MD5(NULL), MD5(1.50)"));
        assertEquals(Arrays.asList(List.of(""), List.of(), null, List.of("a", "😀", "b"), "VARCHAR[]",
                        List.of("12", "5"), List.of("a")),
                row("STRING_SPLIT('', ','), STRING_SPLIT('', ''), STRING_SPLIT(NULL, ','), STRING_SPLIT('a😀b', ''), "
                        + "TYPEOF(STRING_SPLIT('a', ',')), STRING_SPLIT(12.5, '.'), STRING_SPLIT('a', 1)"));
        assertEquals(List.of(false, false, true),
                row("STRING_SPLIT('', ',') = STRING_SPLIT('', ''), STRING_SPLIT('', ',') = STRING_SPLIT('a', 'a'), "
                        + "STRING_SPLIT('a,b', ',') = STRING_SPLIT('a,b', ',')"));
        // A list is refused as text when planned.
        fails("FORMAT('{}', STRING_SPLIT('a,b', ','))", Kind.INVALID, "FORMAT cannot read a list as text");
    }

    @Test
    void testEStringsReadBackslashEscapes() {
        assertEquals(List.of("a\\b", "it's", 1L, "A", "a'b", 5L),
                row("E'a\\\\b', E'it\\'s', LENGTH(E'\\x41'), E'\\101', E'a''b', LENGTH(E'\\n\\r\\t\\b\\f')"));
    }

    @Test
    void testEStringsReadEachEscape() {
        // An octal escape takes up to three digits, a hex one up to two.
        assertEquals(List.of("\n\r\t\b\f", "8q", "\004g", "A12", 1L),
                row("E'\\n\\r\\t\\b\\f', E'\\8\\q', E'\\x4g', E'\\101\\0612', LENGTH(E'\\777')"));
    }

    @Test
    void testEStringsRefuseABadOrAUnicodeEscape() {
        // The messages, raised while parsing.
        failsWith(engine.execute("SELECT E'\\xZZ'"), Kind.INVALID, "invalid \\x escape");
        failsWith(engine.execute("SELECT E'\\u0041'"), Kind.INVALID, "\\u escapes in E strings are not supported");
    }

    @Test
    void testDollarQuotedStringsTakeTheirTextAsWritten() {
        // A tag never closed fails.
        assertEquals(List.of("a\\n''b", "x$y", ""), row("$$a\\n''b$$, $q_$x$y$q_$, $$$$"));
        failsWith(engine.execute("SELECT $a$x$b$"), Kind.INVALID);
    }

    @Test
    void testAdjacentStringsJoinOnlyAcrossALineBreak() {
        // On one line the second string is not read.
        assertEquals(List.of("abc"), row("'a' \r\n  'b'\n\n'c'"));
        failsWith(engine.execute("SELECT 'a' 'b'"), Kind.INVALID);
    }

    @Test
    void testRegularExpressionsAsRE2MatchesThem() {
        assertEquals(List.of(true, true, false, false, true, true, false),
                row("REGEXP_MATCHES('abc', 'b.'), REGEXP_MATCHES('ABC', 'b', 'i'), "
                        + "REGEXP_MATCHES('abc', '^b'), REGEXP_MATCHES(E'a\\nb', 'a.b'), "
                        + "REGEXP_MATCHES(E'a\\nb', 'a.b', 's'), REGEXP_FULL_MATCH('abc', 'a.c'), "
                        + "REGEXP_FULL_MATCH('abc', 'a')"));
        assertEquals(List.of("aXcb", "aXcX", "a[b]c", "-a-b-c-", "-a-c-", "bac"),
                row("REGEXP_REPLACE('abcb', 'b', 'X'), REGEXP_REPLACE('abcb', 'b', 'X', 'g'), "
                        + "REGEXP_REPLACE('abc', '(b)', '[\\1]'), "
                        + "REGEXP_REPLACE('abc', 'x*', '-', 'g'), "
                        + "REGEXP_REPLACE('abc', 'b*', '-', 'g'), "
                        + "REGEXP_REPLACE('abc', '(a)(b)', '\\2\\1')"));
        assertEquals(List.of("c", "", "bc", ""),
                row("REGEXP_EXTRACT('abc', '(b)(c)', 2), REGEXP_EXTRACT('abc', 'z'), "
                        + "REGEXP_EXTRACT('abc', 'b.'), REGEXP_EXTRACT('abc', '(z)?b', 1)"));
        fails("REGEXP_MATCHES('a', '(')", Kind.INVALID, "missing )");
        fails("REGEXP_MATCHES('a', 'a{1001}')", Kind.INVALID, "invalid repetition size");
        fails("REGEXP_MATCHES('a', '(a)\\1')", Kind.INVALID, "invalid escape sequence");
        fails("REGEXP_MATCHES('a', 'a', 'q')", Kind.INVALID, "option");
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void testARegularExpressionCannotRunAway() {
        assertEquals(List.of(false), row("REGEXP_MATCHES(REPEAT('a', 30000) || '!', '(a*)*b')"));
    }

    @Test
    void testRegularExpressionsCountCodePointsAndReadOptions() {
        assertEquals(List.of("😀b", "-😀-a-😀-", true, true, "\\\\\\", "axc"),
                row("REGEXP_EXTRACT('a😀bc', '.b'), REGEXP_REPLACE('😀a😀', '', '-', 'g'), "
                        + "REGEXP_MATCHES('😀', '^.$'), REGEXP_FULL_MATCH('ab', 'a|ab'), "
                        + "REGEXP_REPLACE('aaa', 'a', '\\\\', 'g'), REGEXP_REPLACE('abc', 'B', 'x', 'gi')"));
        assertEquals(List.of("xaxbxaxbx", "xbxcx", "-a-a-a-", "ax\\c"),
                row("REGEXP_REPLACE('abab', '(?:)', 'x', 'g'), REGEXP_REPLACE('abc', 'a|', 'x', 'g'), "
                        + "REGEXP_REPLACE('aaa', 'a*?', '-', 'g'), REGEXP_REPLACE('abc', 'b', 'x\\')"));
        // The last of i and c wins, and of s and m.
        assertEquals(List.of(false, true, false, true),
                row("REGEXP_MATCHES('aXb', 'x', 'ic'), REGEXP_MATCHES('aXb', 'x', 'ci'), "
                        + "REGEXP_MATCHES(E'a\\nb', 'a.b', 'sm'), REGEXP_MATCHES(E'a\\nb', 'a.b', 'ms')"));
        // A value that is not text is read in its CAST to VARCHAR form.
        assertEquals(List.of(true, true, "1x3", "VARCHAR"),
                row("REGEXP_MATCHES(12.50, '\\.5'), REGEXP_MATCHES(DATE '2024-01-15', '^2024-01'), "
                        + "REGEXP_REPLACE(123, '2', 'x'), TYPEOF(REGEXP_EXTRACT('a', 'a'))"));
        assertEquals(Arrays.asList(null, null, null, null, null),
                row("REGEXP_MATCHES(NULL, 'a'), REGEXP_MATCHES('a', NULL), REGEXP_REPLACE('a', 'a', NULL), "
                        + "REGEXP_EXTRACT('a', 'a', NULL), REGEXP_MATCHES('a', 'a', NULL)"));
    }

    @Test
    void testRegularExpressionErrors() {
        fails("REGEXP_MATCHES('a', 'a', 'g')", Kind.INVALID, "Unrecognized Regex option g");
        fails("REGEXP_EXTRACT('abc', '(b)', 2)", Kind.INVALID,
                "REGEXP_EXTRACT group 2 is not in the pattern, which has 1");
        fails("REGEXP_EXTRACT('abc', '(b)', -1)", Kind.INVALID,
                "REGEXP_EXTRACT group -1 is not in the pattern, which has 1");
        fails("REGEXP_EXTRACT('abc', '(b)', 1.5)", Kind.INVALID,
                "REGEXP_EXTRACT takes an integer for argument 3, not decimal");
        fails("REGEXP_EXTRACT('abc', '(b)', '1')", Kind.INVALID,
                "REGEXP_EXTRACT takes an integer for argument 3, not string");
        fails("REGEXP_REPLACE('abc', 'b', '\\2')", Kind.INVALID, "invalid rewrite pattern: \\2 names no group");
        fails("REGEXP_REPLACE('abc', 'b', '\\x')", Kind.INVALID,
                "invalid rewrite pattern: a backslash must precede a digit or a backslash");
        fails("REGEXP_MATCHES('a')", Kind.INVALID, "REGEXP_MATCHES takes 2 to 3 arguments, not 1");
        // SIMILAR TO's pattern is matched whole, so its message shows the whole form.
        fails("'abc' SIMILAR TO '('", Kind.INVALID, "missing ): (?:()\\z");
    }
}
