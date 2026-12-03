package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * General SQL correctness: aggregate and arithmetic semantics, an unsupported feature, unknown qualifiers and
 * aggregates outside the select list, overflow and exact averages, scaled-decimal arithmetic, function result types
 * written to Parquet, the numbering of a join's collided names, the correctness fixture's tables, and the SQL corpora
 * run for engine defects.
 */
class CorrectnessTests {

    private SQLEngine engine;

    private static List<Object> sorted(final List<Object> values) {
        final var out = new ArrayList<>(values);
        out.sort(null);
        return out;
    }

    private static List<String> names(final Table table) {
        return table.schema().fields().stream().map(Field::name).toList();
    }

    private static Field field(final Table table) {
        return table.schema().fields().getFirst();
    }

    private static Map<String, Object> row(final Object... pairs) {
        final var row = new LinkedHashMap<String, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private static Table ints(final String name, final String column, final long... values) {
        return ok(Table.of(name, List.of(ok(IntegerColumn.of(column, DataType.INT64,
                Arrays.stream(values).boxed().toList(), false))),
                new Schema(List.of(Field.of(column, DataType.INT64, false)))));
    }

    private static Field decimal(final String name, final int scale) {
        return new Field(name, DataType.DECIMAL, false, Map.of(), null, List.of(), 10, scale, null);
    }

    private static Table decimals(final List<String> columns, final int scale, final long... unscaled) {
        final var data = columns.stream().map(column -> ok(ListColumn.of(column, DataType.DECIMAL,
                List.of(BigInteger.valueOf(unscaled[columns.indexOf(column)])), false))).toList();
        return ok(Table.of("t", List.copyOf(data),
                new Schema(columns.stream().map(column -> decimal(column, scale)).toList())));
    }

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.defaults()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Table query(final String sql) {
        return ok(engine.execute(sql));
    }

    private List<Object> values(final String sql, final String column) {
        return query(sql).column(column).value().orElseThrow().values();
    }

    // semantics: a table with a group column and a nullable value column

    private void sales() {
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(ListColumn.of("region", DataType.STRING, List.of("e", "e", "w"), false)),
                ok(ListColumn.of("amt", DataType.INT64, Arrays.asList(10L, 20L, null), true))),
                new Schema(List.of(Field.of("region", DataType.STRING, false),
                        Field.of("amt", DataType.INT64, true)))))));
    }

    @Test
    void testGlobalAggregateOverEmptyInputYieldsOneNULL0Row() {
        sales();
        final var table = query("SELECT COUNT(*) AS c, MAX(amt) AS m, SUM(amt) AS s FROM t WHERE amt > 100000");
        assertEquals(1, table.rows().size());
        final var row = table.rows().getFirst();
        assertEquals(0L, row.get("c"));
        assertNull(row.get("m"));
        assertNull(row.get("s"));
    }

    @Test
    void testSUMOverAnAllNULLGroupIsNULLNot0() {
        sales();
        final var sums = new HashMap<Object, Object>();
        for (final var row : query("SELECT region, SUM(amt) AS s FROM t GROUP BY region ORDER BY region").rows()) {
            sums.put(row.get("region"), row.get("s"));
        }
        // An integer SUM is a lossless decimal.
        assertEquals(new Decimal(BigInteger.valueOf(30), 0), sums.get("e"));
        // The only w row has a NULL amount.
        assertNull(sums.get("w"));
    }

    @Test
    void testIntegerModuloByZeroIsAnErrorNoCrash() {
        sales();
        // Division and modulo by zero raise, as in PostgreSQL.
        failsWith(engine.execute("SELECT amt % 0 AS r FROM t"), Kind.INVALID, "division by zero");
    }

    @Test
    void testModuloTakesTheSignOfTheDividendSQLSemantics() {
        ok(engine.register("neg", ints("neg", "v", -7, 7, -8)));
        // The remainder, as SQL has it: the sign of the dividend, not a Euclidean modulo.
        assertEquals(List.of(-1L, 1L, -2L), values("SELECT v % 3 AS m FROM neg", "m"));
    }

    @Test
    void testNumericVsStringOrderedComparisonFailsLoud() {
        sales();
        failsWith(engine.execute("SELECT region FROM t WHERE amt > 'x'"), Kind.INVALID);
    }

    @Test
    void testColumnsFollowTheSELECTListNotKeysAggs() {
        sales();
        assertEquals(List.of("c", "region"), names(query("SELECT COUNT(*) AS c, region FROM t GROUP BY region")));
    }

    @Test
    void testAGroupKeyAliasIsHonored() {
        sales();
        assertEquals(List.of("r", "c"), names(query("SELECT region AS r, COUNT(*) AS c FROM t GROUP BY region")));
    }

    @Test
    void testISNULLSelectsTheNullRows() {
        sales();
        assertEquals(List.of("w"), values("SELECT region FROM t WHERE amt IS NULL", "region"));
    }

    @Test
    void testISNOTNULLSelectsTheNonNullRows() {
        sales();
        assertEquals(2, query("SELECT region FROM t WHERE amt IS NOT NULL ORDER BY region").rows().size());
    }

    // unsupported features

    @Test
    void testAnUnsupportedPlannerFeatureThrowsUnsupportedError() {
        ok(engine.register("t", ints("t", "id", 1, 2)));
        // A correlated subquery over an aggregate is not decorrelated yet.
        failsWith(engine.execute("SELECT * FROM t a WHERE id IN (SELECT MAX(b.id) FROM t b WHERE b.id = a.id)"),
                Kind.UNSUPPORTED);
    }

    // Unknown qualifiers, and aggregates only in ORDER BY or HAVING

    private void reviewed() {
        ok(engine.register("t", ints("t", "n", 1, 2, 3, 4)));
    }

    @Test
    void testAnUnknownTableQualifierFailsLoud() {
        reviewed();
        // A qualifier the schema does not carry is a typo, not a bare match.
        failsWith(engine.execute("SELECT typo.n FROM t"), Kind.INVALID);
        failsWith(engine.execute("SELECT n FROM t WHERE typo.n = 1"), Kind.INVALID);
    }

    @Test
    void testAnAggregateOnlyInORDERBYIsAGlobalAggregate() {
        reviewed();
        assertEquals(List.of(row("x", 1L)), query("SELECT 1 AS x FROM t ORDER BY SUM(n)").rows());
    }

    @Test
    void testAnAggregateOnlyInHAVINGIsAGlobalAggregate() {
        reviewed();
        assertEquals(1, query("SELECT 1 AS x FROM t HAVING SUM(n) > 5").rows().size());
        assertEquals(0, query("SELECT 1 AS x FROM t HAVING SUM(n) > 500").rows().size());
    }

    @Test
    void testSELECTStarWithAGlobalAggregateFailsLoud() {
        reviewed();
        failsWith(engine.execute("SELECT * FROM t ORDER BY SUM(n)"), Kind.UNSUPPORTED);
    }

    // Integer overflow, exact averages and three-valued CASE conditions

    @Test
    void testOverflowingInt64MultiplyFailsLoudNoSilentWrap() {
        ok(engine.register("t", ints("t", "a", 1L << 40)));
        failsWith(engine.execute("SELECT a * a AS p FROM t"), Kind.INVALID);
    }

    @Test
    void testNonOverflowingInt64ArithmeticStaysInt64() {
        ok(engine.register("t", ints("t", "a", 3, 4)));
        final var table = query("SELECT a * 2 AS p FROM t");
        assertEquals(List.of(6L, 8L), sorted(table.column("p").value().orElseThrow().values()));
        assertEquals(DataType.INT64, field(table).type());
    }

    @Test
    void testDecimalOperandsComposeInPerRowArithmetic() {
        ok(engine.register("t", ok(Table.of("t", List.of(ok(ListColumn.of("d", DataType.DECIMAL,
                List.of(BigInteger.valueOf(3), BigInteger.valueOf(4)), false))),
                new Schema(List.of(decimal("d", 0)))))));
        assertEquals(List.of(BigInteger.valueOf(6), BigInteger.valueOf(8)),
                sorted(values("SELECT d + d AS s FROM t", "s")));
    }

    @Test
    void testAVGOfLargeIntsUsesAnExactNumerator() {
        final var big = 9007199254740993L; // 2^53 + 1
        ok(engine.register("t", ints("t", "a", big, big)));
        final var mean = (Double) values("SELECT AVG(a) AS m FROM t", "m").getFirst();
        assertEquals((double) big, mean, 2.0);
    }

    @Test
    void testCASEWithATrueORNullConditionMatches3VL() {
        ok(engine.register("t", ints("t", "a", 1)));
        assertEquals(List.of("y"), values("SELECT CASE WHEN (a = 1 OR NULL) THEN 'y' ELSE 'n' END AS c FROM t", "c"));
    }

    // Scaled-decimal arithmetic is scale-correct; decimal(10, 2), 1.50 is 150 unscaled

    @Test
    void testAddKeepsScale2UnscaledAddResultScale2() {
        ok(engine.register("t", decimals(List.of("a"), 2, 150)));
        final var table = query("SELECT a + a AS s FROM t");
        assertEquals(2, field(table).scale());
        assertEquals(List.of(BigInteger.valueOf(300)), table.column("s").value().orElseThrow().values()); // 3.00
    }

    @Test
    void testMultiplyAddsScalesResultScale4() {
        ok(engine.register("t", decimals(List.of("a", "b"), 2, 150, 230)));
        final var table = query("SELECT a * b AS p FROM t");
        assertEquals(4, field(table).scale());
        assertEquals(List.of(BigInteger.valueOf(34500)), table.column("p").value().orElseThrow().values()); // 3.4500
    }

    @Test
    void testDecimalPlusIntLiteralAlignsScale() {
        ok(engine.register("t", decimals(List.of("a"), 2, 150)));
        final var table = query("SELECT a + 3 AS s FROM t");
        assertEquals(2, field(table).scale());
        assertEquals(List.of(BigInteger.valueOf(450)), table.column("s").value().orElseThrow().values()); // 4.50
    }

    // Function result types, written to Parquet

    @Test
    void testABSIntToInt64MODIntIntToInt32COALESCEIntDoubleToFloat64AllParquetWritable() {
        ok(engine.register("t", ok(Table.of("t", List.of(
                ok(ListColumn.of("i", DataType.INT32, Arrays.asList(5, null, -3), true)),
                ok(FloatColumn.of("d", DataType.FLOAT64, List.of(1.5, 2.5, 3.5), false))),
                new Schema(List.of(Field.of("i", DataType.INT32, true), Field.of("d", DataType.FLOAT64, false)))))));
        final var table = query("SELECT ABS(i) AS a, MOD(i, 2) AS m, COALESCE(i, d) AS c FROM t");
        final var types = table.schema().fields().stream().map(Field::type).toList();
        assertEquals(List.of(DataType.INT64, DataType.INT32, DataType.FLOAT64), types);
        // The COALESCE column holds doubles (the int coerced), not raw ints.
        assertTrue(
                table.column("c").value().orElseThrow().values().stream().allMatch(value -> value instanceof Double));
        assertEquals(Arrays.asList(5L, null, 3L), table.column("a").value().orElseThrow().values());
        // Every column writes to Parquet and reads back.
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://n/fn.parquet").value();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, location, table));
        final var reader = new ParquetReader(ParquetOptions.defaults());
        final var back = ok(reader.read(storage, location, ScanOptions.defaults()));
        assertEquals(3, back.size());
        assertEquals(Arrays.asList(5L, null, 3L), back.column("a").value().orElseThrow().values());
    }

    @Test
    void test8ACASESQLStatementParsesAndExecutes() {
        ok(engine.register("t", ints("t", "id", 0, 2, 5)));
        assertEquals(List.of("small", "big", "big"),
                values("SELECT CASE WHEN id > 1 THEN 'big' ELSE 'small' END AS c FROM t", "c"));
    }

    // Join-column naming

    @Test
    void testSQLJoinNumbersCollidedNamesViaSharedDisambiguate() {
        for (final var name : List.of("a", "b")) {
            ok(engine.register(name, ok(Table.of(name, List.of(
                    ok(IntegerColumn.of("k", DataType.INT64, List.of(1L, 2L), false)),
                    ok(ListColumn.of("v", DataType.STRING, List.of(name + "1", name + "2"), false))),
                    new Schema(List.of(Field.of("k", DataType.INT64, false),
                            Field.of("v", DataType.STRING, false)))))));
        }
        // The second of the two collided v fields, a.v and b.v, is numbered v_1.
        final var names = names(query("SELECT * FROM a JOIN b ON a.k = b.k"));
        assertTrue(names.contains("v"), names::toString);
        assertTrue(names.contains("v_1"), names::toString);
    }

    /**
     * The correctness fixture: the tables of {@link JoinTests#correctness}.
     */
    @Nested
    class CorrectnessFixture {

        private SQLEngine fixture;

        @BeforeEach
        void setup() {
            fixture = JoinTests.correctness(EngineOptions.defaults());
        }

        @AfterEach
        void teardown() {
            fixture.close();
        }

        private List<DataType> types(final String sql) {
            return ok(fixture.execute(sql)).schema().fields().stream().map(Field::type).toList();
        }

        @Test
        void testHasTheSpecTypes() {
            assertEquals(List.of(DataType.INT32, DataType.STRING, DataType.INT32, DataType.FLOAT64, DataType.STRING),
                    types("SELECT * FROM t"));
            assertEquals(List.of(DataType.INT64, DataType.INT32, DataType.FLOAT64, DataType.STRING),
                    types("SELECT * FROM u"));
        }

        @Test
        void testFiltersOnAColumnOutsideTheProjection() {
            assertEquals(List.of(List.of("Alice"), List.of("Carol"), List.of("Eve")), JoinTests.values(fixture,
                    "SELECT name FROM t WHERE age > 25 ORDER BY id"));
        }

        @Test
        void testKeepsTheNULLRow() {
            assertEquals(List.of(Arrays.asList(4L, null, null, null, null)), JoinTests.values(fixture,
                    "SELECT * FROM t WHERE id = 4"));
            assertEquals(List.of(List.of(5L)), JoinTests.values(fixture, "SELECT COUNT(*) FROM u"));
        }

        @Test
        void testOpensWritableOnRequest() {
            try (var writable = JoinTests.correctness(EngineOptions.builder().readOnly(false).build())) {
                ok(writable.execute("CREATE VIEW v AS SELECT id FROM t WHERE id < 3"));
                assertEquals(List.of(List.of(1L), List.of(2L)), JoinTests.values(writable,
                        "SELECT id FROM v ORDER BY id"));
            }
        }
    }

    /**
     * The differential corpus {@code sql/parser/sql_corpus.sql}, each entry's statements run in order on a writable
     * correctness fixture, and the SQL of {@code sql/parser/corpus.jsonl} (the corpus the parser's {@code CorpusTests}
     * reads). A statement may fail as SQL, but never with an engine defect: a marker of an unbound expression or a
     * disagreeing plan, or an unchecked exception that reached the engine's boundary. No error message of either
     * corpus ({@code compliance.sql} too) carries JVM exception text. {@link AnswerTests} compares the answers with the
     * reference answers.
     */
    @Nested
    @Timeout(300)
    class Corpus {

        private static final List<String> MARKERS = List.of("Bad state", "is not bound", "Unbound",
                "The physical plan for");

        private static final Pattern BLOCKS = Pattern.compile("^;;[ \\t]*$", Pattern.MULTILINE);
        private static final Pattern TAG = Pattern.compile("^--\\s*([A-Z]+-[A-Z]*\\d+\\w*)");
        private static final Pattern LEAKS = Pattern.compile("Exception|Throwable|java\\.|StackOverflow|OutOfMemory"
                + "|@[0-9a-f]{6,}");
        private static final Pattern ENDS = Pattern.compile(";[ \\t]*\n");

        /**
         * The entries of the differential corpus: each tagged block's tag and its statements.
         */
        private static List<Arguments> entries() throws IOException {
            return entries("sql_corpus.sql");
        }

        /**
         * The entries of {@code file}: each tagged block's tag and its statements.
         */
        private static List<Arguments> entries(final String file) throws IOException {
            final String corpus;
            try (var stream = CorrectnessTests.class.getResourceAsStream("parser/" + file)) {
                corpus = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
            }
            final var out = new ArrayList<Arguments>();
            for (final var block : BLOCKS.split(corpus, -1)) {
                final var lines = List.of(block.split("\n", -1));
                final var tags = lines.stream().map(TAG::matcher).filter(Matcher::find).map(match -> match.group(1))
                        .toList();
                var start = 0;
                while (start < lines.size() && (lines.get(start).isBlank()
                        || lines.get(start).stripLeading().startsWith("--"))) {
                    start++;
                }
                if (start == lines.size() || tags.isEmpty()) {
                    continue;
                }
                final var statements = Stream.of(ENDS.split(String.join("\n", lines.subList(start, lines.size()))
                        .stripTrailing(), -1)).map(String::strip).filter(statement -> !statement.isEmpty()).toList();
                out.add(Arguments.of(tags.getFirst(), statements));
            }
            return out;
        }

        /**
         * The statements' engine defects on a fresh writable correctness fixture, run in order.
         */
        private static List<String> problems(final List<String> statements) {
            final var out = new ArrayList<String>();
            try (var fixture = JoinTests.correctness(EngineOptions.builder().readOnly(false).build())) {
                for (final var statement : statements) {
                    if (fixture.execute(statement) instanceof Err<Table, ErrorDetails>(var error)
                            && (error.cause() instanceof RuntimeException
                                    || MARKERS.stream().anyMatch(error.message()::contains))) {
                        out.add(statement + " -> " + error + " (" + error.cause() + ")");
                    }
                }
            }
            return out;
        }

        @SuppressWarnings("unchecked")
        private static List<String> statements() throws IOException {
            final var out = new ArrayList<String>();
            try (var stream = CorrectnessTests.class.getResourceAsStream("parser/corpus.jsonl");
                    var reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
                for (var line = reader.readLine(); line != null; line = reader.readLine()) {
                    if (!line.isBlank()) {
                        out.add((String) ((Map<String, Object>) ok(JSON.parse(line))).get("sql"));
                    }
                }
            }
            return out;
        }

        @Test
        void testTheCorpusIsRead() throws IOException {
            assertTrue(entries().size() > 400, String.valueOf(entries().size()));
            final var ids = entries().stream().map(entry -> (String) entry.get()[0]).toList();
            assertEquals(ids.size(), Set.copyOf(ids).size());
            final String corpus;
            try (var stream = CorrectnessTests.class.getResourceAsStream("parser/sql_corpus.sql")) {
                corpus = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
            }
            final var headers = Pattern.compile("^--\\s*(?:deviations|extensions|known):(.*)$", Pattern.MULTILINE)
                    .matcher(corpus);
            final var named = new ArrayList<String>();
            while (headers.find()) {
                Stream.of(headers.group(1).split(",")).map(item -> item.split("=")[0].strip())
                        .filter(item -> !item.isEmpty()).forEach(named::add);
            }
            assertTrue(named.size() > 10, named.toString());
            assertEquals(List.of(), named.stream().filter(id -> !ids.contains(id)).toList());
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("entries")
        void testPlansFullyTyped(final String id, final List<String> statements) {
            assertEquals(List.of(), problems(statements));
        }

        @ParameterizedTest(name = "{0}")
        @ValueSource(strings = {"sql_corpus.sql", "compliance.sql"})
        void testNoErrorMessageInFileHasExceptionText(final String file) throws IOException {
            final var leaked = new ArrayList<String>();
            for (final var entry : entries(file)) {
                try (var fixture = JoinTests.correctness(EngineOptions.builder().readOnly(false).build())) {
                    for (final var statement : (List<?>) entry.get()[1]) {
                        if (fixture.execute((String) statement) instanceof Err<Table, ErrorDetails>(var error)) {
                            if (LEAKS.matcher(error.message()).find()) {
                                leaked.add(entry.get()[0] + ": " + error.message().lines().findFirst().orElse(""));
                            }
                            break;
                        }
                    }
                }
            }
            assertEquals(List.of(), leaked);
        }

        @Test
        void testEveryParserCorpusStatementPlansFullyTyped() throws IOException {
            final var statements = statements();
            assertEquals(1070, statements.size());
            final var problems = new ArrayList<String>();
            for (final var statement : statements) {
                problems.addAll(problems(List.of(statement)));
            }
            assertEquals(List.of(), problems);
        }
    }
}
