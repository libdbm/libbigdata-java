package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Nested values as text, as DuckDB 1.5.5 writes and reads them: CAST to VARCHAR and the CSV writer quote and escape a
 * value inside that the reader would split or read as another value, and text casts back to the value. Ported from
 * Dart's {@code nested_values_test.dart} and the text cases of its {@code cast_forms_test.dart}.
 */
class NestedValueTests {

    // Values nested two levels down, of each type that has a text form of its own.
    private static final String NESTED = "SELECT [[1, 2.5]] AS l, {'a': [2.5], 'd': [DATE '2024-01-02'], "
            + "'t': [TIMESTAMP '2024-01-02 03:04:05.5']} AS s, MAP {'k': [1.25]} AS m, [[DATE '2024-01-02']] AS d, "
            + "[[TIMESTAMP '2024-01-02 03:04:05.5']] AS t";

    // Strings DuckDB's text reader would split, or read as another value, and plain ones.
    private static final String AWKWARD = "SELECT ['a:b', 'd,e', '', 'NULL', 'null', ' a', 'a ', 'a b', "
            + "'a\\b', 'it''s', 'x\"y', '[a]', '{a}', '(a)', 'a=b', 'it''s\\x', NULL] AS l, "
            + "{'k': 'a,b', 'a b': 'y', 'it''s': 'z'} AS s, "
            + "MAP {'a,b': 'c:d', 'x': '', 'NULL': 'NULL', 'a b': ' '} AS m";

    // What the duckdb 1.5.5 CLI writes for them.
    private static final List<String> TEXTS = List.of(
            "['a:b', 'd,e', '', 'NULL', 'null', ' a', 'a ', a b, a\\b, 'it\\'s', 'x\"y', '[a]', '{a}', '(a)', "
                    + "'a=b', 'it\\'s\\\\x', NULL]",
            "{'k': 'a,b', 'a b': y, 'it\\'s': z}", "{'a,b'='c:d', x='', 'NULL'='NULL', a b=' '}");

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private List<Object> row(final String sql) {
        return new ArrayList<>(ok(engine.execute(sql)).rows().getFirst().values());
    }

    @Test
    void testCASTToVARCHARWritesEachNestedValueAsItsText() {
        // A timestamp inside is quoted, as DuckDB 1.5.5 quotes text holding a `:`.
        assertEquals(List.of("[[1.0, 2.5]]", "{'a': [2.5], 'd': [2024-01-02], 't': ['2024-01-02 03:04:05.5']}",
                "{k=[1.25]}", "[[2024-01-02]]", "[['2024-01-02 03:04:05.5']]"),
                row(
                        "SELECT CAST(l AS VARCHAR), CAST(s AS VARCHAR), CAST(m AS VARCHAR), CAST(d AS VARCHAR), "
                                + "CAST(t AS VARCHAR) FROM (" + NESTED + ") q"));
    }

    @Test
    void testCASTToVARCHARQuotesAndEscapesTextInside() {
        assertEquals(TEXTS, row("SELECT CAST(l AS VARCHAR), CAST(s AS VARCHAR), CAST(m AS VARCHAR) FROM ("
                + AWKWARD + ") q"));
    }

    @Test
    void testTheTextReadsBackAsTheSameValue() {
        assertEquals(List.of(true, true, true), row("SELECT CAST(CAST(l AS VARCHAR) AS VARCHAR[]) = l, "
                + "CAST(CAST(s AS VARCHAR) AS STRUCT(k VARCHAR, \"a b\" VARCHAR, \"it's\" VARCHAR)) = s, "
                + "CAST(CAST(m AS VARCHAR) AS MAP(VARCHAR, VARCHAR)) = m FROM (" + AWKWARD + ") q"));
    }

    @Test
    void testTheCSVWriterWritesItAsCASTDoes() {
        final var csv = ok(new CSVWriter(CSVOptions.defaults()).text(ok(engine.execute(AWKWARD))));
        final var quoted = TEXTS.stream().map(text -> "\"" + text.replace("\"", "\"\"") + "\"").toList();
        assertEquals(String.join(",", quoted), csv.split("\n")[1]);
    }

    @Test
    void testTextCastsToEachNestedType() {
        assertEquals(List.of(List.of(1L, 2L), Map.of("a", 1L, "b", "x y"), Map.of(1L, 2.5), List.of(List.of(1L),
                List.of())), row(
                        "SELECT CAST(' [1, 2] ' AS BIGINT[]), CAST('{a: 1, \"b\": ''x y''}' AS "
                                + "STRUCT(a BIGINT, b VARCHAR)), CAST('{1=2.5}' AS MAP(BIGINT, DOUBLE)), "
                                + "CAST('[[1], []]' AS BIGINT[][])"));
        final var nobody = new HashMap<String, Object>();
        nobody.put("a", null);
        nobody.put("b", null);
        assertEquals(List.of(Arrays.asList(null, "NULL"), nobody), row("SELECT CAST('[NULL, \"NULL\"]' AS VARCHAR[]), "
                + "CAST('{a: NULL}' AS STRUCT(a BIGINT, b BIGINT))"));
    }

    @Test
    void testTRYCASTFromTextIsNULLAtTheLevelThatDoesNotRead() {
        assertEquals(Arrays.asList(List.of(Arrays.asList(1L, null), List.of(2L)), null, Arrays.asList(null,
                List.of(3L))), row(
                        "SELECT TRY_CAST('[[1, x], [2]]' AS INTEGER[][]), TRY_CAST('[1, 2' AS INTEGER[]), "
                                + "TRY_CAST('[x, [3]]' AS INTEGER[][])"));
    }

    @Test
    void testTextThatIsNoValueAKeyNamingNoMemberAndANullOrRepeatedMapKeyAreErrors() {
        failsWith(engine.execute("SELECT CAST('[1, 2' AS INTEGER[])"), Kind.INVALID,
                "Type VARCHAR with value '[1, 2' can't be cast to the destination type INTEGER[]");
        failsWith(engine.execute("SELECT CAST('{c: 1}' AS STRUCT(a INTEGER))"), Kind.INVALID,
                "can't be cast to the destination type STRUCT(a INTEGER)");
        failsWith(engine.execute("SELECT CAST('{NULL=1}' AS MAP(INTEGER, INTEGER))"), Kind.INVALID,
                "can't be cast to the destination type MAP(INTEGER, INTEGER)");
        failsWith(engine.execute("SELECT CAST('{1=2, 01=3}' AS MAP(INTEGER, INTEGER))"), Kind.INVALID,
                "Map keys must be unique");
        failsWith(engine.execute("SELECT TRY_CAST('{1=2, 01=3}' AS MAP(INTEGER, INTEGER))"), Kind.INVALID,
                "Map keys must be unique");
        assertEquals(Arrays.asList(null, null, null), row("SELECT TRY_CAST('[1, 2' AS INTEGER[]), "
                + "TRY_CAST('{c: 1}' AS STRUCT(a INTEGER)), TRY_CAST('{NULL=1}' AS MAP(INTEGER, INTEGER))"));
    }

    private static Decimal decimal(final long unscaled, final int scale) {
        return new Decimal(BigInteger.valueOf(unscaled), scale);
    }

    // A decimal held unscaled inside a nested value is given at its field's scale, as at the top level.
    @Test
    void testRowsGiveANestedDecimalAtItsScale() {
        final var row = ok(engine.execute(NESTED)).rows().getFirst();
        assertEquals(List.of(List.of(decimal(10, 1), decimal(25, 1))), row.get("l"));
        assertEquals(List.of(decimal(25, 1)), ((Map<?, ?>) row.get("s")).get("a"));
        assertEquals(Map.of("k", List.of(decimal(125, 2))), row.get("m"));
        assertEquals(row, ok(engine.execute(NESTED)).row(0));
    }

    @Test
    void testToStringAndDescribeWriteANestedDecimalAtItsScale() {
        final var table = ok(engine.execute(NESTED));
        assertTrue(table.toString().contains("[[1.0, 2.5]]"), table.toString());
        assertTrue(table.describe(1).contains("{k=[1.25]}") || table.describe(1).contains("{k: [1.25]}"),
                table.describe(1));
    }

    @Test
    void testTheRowsRoundTripThroughTableRows() {
        final var table = ok(engine.execute(NESTED));
        final var back = ok(Table.rows("t", table.rows(), table.schema()));
        for (var i = 0; i < table.width(); i++) {
            assertEquals(table.column(i).value(0), back.column(i).value(0), table.schema().get(i).name());
        }
    }

    @Test
    void testTheJSONWriterWritesANestedDecimalAsANumberAtItsScale() {
        final var text = ok(new JSONWriter(JSONOptions.defaults()).text(ok(engine.execute(NESTED))));
        assertTrue(text.contains("\"l\":[[1.0,2.5]]"), text);
        assertTrue(text.contains("\"m\":{\"k\":[1.25]}"), text);
    }

    @Test
    void testParquetAndArrowFilesReadBackAtTheScale(@TempDir final Path directory) {
        final var table = ok(engine.execute(NESTED));
        final var local = new LocalStorage();
        final var parquet = Location.file(directory.resolve("n.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(local, parquet, table));
        final var arrow = Location.file(directory.resolve("n.arrow").toString());
        ok(new ArrowWriter(ArrowOptions.defaults()).write(local, arrow, table));
        for (final var back : List.of(ok(new ParquetReader(ParquetOptions.defaults()).read(local, parquet,
                ScanOptions.defaults())), ok(
                        new ArrowReader(ArrowOptions.defaults()).read(local, arrow, ScanOptions
                                .defaults())))) {
            assertEquals(table.rows(), back.rows());
        }
    }
}
