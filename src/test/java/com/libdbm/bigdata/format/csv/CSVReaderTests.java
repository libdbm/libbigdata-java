package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the typed values the CSV reader reads from text.
 */
class CSVReaderTests {

    private static Result<Table, ErrorDetails> attempt(final CSVOptions options, final String text) {
        return new CSVReader(options).read(text, ScanOptions.defaults());
    }

    private static Table read(final CSVOptions options, final String text) {
        return attempt(options, text).value();
    }

    private static Table read(final String text) {
        return read(CSVOptions.defaults(), text);
    }

    private static List<Object> column(final Table table, final String name) {
        final var column = table.column(name).value().orElseThrow();
        final var values = new ArrayList<Object>();
        for (var i = 0; i < table.size(); i++) {
            values.add(column.value(i));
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

    private static Schema schema(final Field... fields) {
        return new Schema(List.of(fields));
    }

    private static List<Object> list(final Object... values) {
        return Arrays.asList(values);
    }

    // CSV values

    private static List<List<Object>> values(final SQLEngine engine, final String sql) {
        return engine.execute(sql).value().rows().stream().map(row -> List.copyOf(row.values())).toList();
    }

    private static String sparse() throws URISyntaxException {
        return Path.of(Objects.requireNonNull(CSVReaderTests.class.getResource("sparse.csv")).toURI()).toString();
    }

    // inference

    private static List<Object> ids(final RowFilter filter, final List<String> projection, final String after)
            throws URISyntaxException {
        final var path = Path.of(Objects.requireNonNull(CSVReaderTests.class.getResource("european.csv")).toURI())
                .toString();
        final var scan = ScanOptions.builder().filter(filter).projection(projection).build();
        var frame = DataFrame.read(new LocalStorage(), Location.file(path), CSVOptions.european(), scan).value();
        if (after != null) {
            frame = frame.filter(after);
        }
        return frame.execute().value().column("id").value().orElseThrow().values();
    }

    private static CSVOptions.Builder int32(final boolean nullable) {
        return CSVOptions.builder().schema(schema(Field.of("n", DataType.INT32, nullable)));
    }

    @Test
    void testATimestampWithoutAZoneIsUTC() {
        final var plain = CSVOptions.builder().schema(schema(Field.of("t", DataType.TIMESTAMP))).build();
        assertEquals(list(Instant.parse("2024-01-01T10:00:00Z")), column(read(plain, "t\n2024-01-01 10:00:00\n"),
                "t"));
        final var formatted = plain.toBuilder().timestamp("yyyy/MM/dd HH:mm").build();
        assertEquals(list(Instant.parse("2024-01-01T10:00:00Z")), column(read(formatted, "t\n2024/01/01 10:00\n"),
                "t"));
    }

    @Test
    void testTheThousandsSeparatorIsStrippedOnlyFromGroupedDigits() {
        final var table = read(CSVOptions.european(), "a;b\n1.2.3;1.234,5\n10.0.1;2.000,25\n");
        assertEquals(DataType.STRING, type(table, "a"));
        assertEquals(list("1.2.3", "10.0.1"), column(table, "a"));
        assertEquals(list(1234.5, 2000.25), column(table, "b"));
    }

    // mixed integer/float columns infer a lossless decimal

    @Test
    void testInferenceTypesBooleansIntegersFloatsAndStrings() {
        final var table = read("b,i,f,s\ntrue,1,1.5,x\nFALSE,-2,2.0,y");
        assertEquals(DataType.BOOLEAN, type(table, "b"));
        assertEquals(DataType.INT64, type(table, "i"));
        assertEquals(DataType.FLOAT64, type(table, "f"));
        assertEquals(DataType.STRING, type(table, "s"));
        assertEquals(list(true, false), column(table, "b"));
        assertEquals(list(1L, -2L), column(table, "i"));
        assertEquals(list(1.5, 2.0), column(table, "f"));
        assertTrue(table.schema().fields().stream().allMatch(Field::nullable));
    }

    @Test
    void testAColumnOfOnlyEmptyFieldsIsAStringOfNulls() {
        final var table = read("a,b\n,1\n,2");
        assertEquals(DataType.STRING, type(table, "a"));
        assertEquals(list(null, null), column(table, "a"));
    }

    @Test
    void testAnEmptyFieldInATypedColumnIsNull() {
        final var table = read("a,b\n1,x\n,y\n3,z");
        assertEquals(DataType.INT64, type(table, "a"));
        assertEquals(list(1L, null, 3L), column(table, "a"));
    }

    @Test
    void testInferTypesFalseKeepsEveryColumnAsAString() {
        final var table = read(CSVOptions.builder().infer(false).build(), "a,b\n1,2.5");
        assertTrue(table.schema().fields().stream().allMatch(field -> field.type() == DataType.STRING));
        assertEquals(List.of(Map.of("a", "1", "b", "2.5")), List.of(table.row(0)));
    }

    @Test
    void testALargeIntegerMixedWithAFloatIsNotRounded() {
        final var table = read("v\n9007199254740993\n0.5\n");
        assertEquals(DataType.DECIMAL, type(table, "v"));
        assertEquals(List.of("9007199254740993.0", "0.5"), text(table, "v"));
    }

    // eager paths keep the decimal scale

    @Test
    void testTheDecimalScaleComesFromTheData() {
        final var table = read("v\n1\n2.25\n");
        final var field = table.schema().field("v").orElseThrow();
        assertEquals(DataType.DECIMAL, field.type());
        assertEquals(2, field.scale());
        assertEquals(List.of("1.00", "2.25"), text(table, "v"));
    }

    @Test
    void testAnAllIntegerColumnIsInt64AndAnAllFloatColumnFloat64() {
        assertEquals(DataType.INT64, type(read("v\n1\n2\n"), "v"));
        assertEquals(DataType.FLOAT64, type(read("v\n1.5\n2.25\n"), "v"));
    }

    @Test
    void testANonFiniteValueKeepsTheColumnFloat64() {
        assertEquals(DataType.FLOAT64, type(read("v\n1\nInfinity\n"), "v"));
    }

    @Test
    void testNullsArePreservedInADecimalColumn() {
        // Only an empty field is null by default, so the test names NULL as a token.
        assertEquals(Arrays.asList("1.0", null, "2.5"), text(read(CSVOptions.builder().nulls(Set.of("", "NULL"))
                .build(), "v\n1\nNULL\n2.5\n"), "v"));
    }

    @Test
    void testTheDecimalScaleIsKeptByReadString() {
        final var table = read("v\n1\n2.25");
        assertEquals(2, table.schema().field("v").orElseThrow().scale());
        assertEquals(List.of("1.00", "2.25"), text(table, "v"));
    }

    @Test
    void testANumericCustomNullTokenNullsOnTheFastPath() {
        final var table = read(CSVOptions.builder().nulls(Set.of("-1")).build(), "v\n5\n-1\n7");
        assertEquals(list(5L, null, 7L), column(table, "v"));
    }

    // exact CSV decimals

    @Test
    void testHexLookingStringsStayStrings() {
        final var table = read("v\n0xFF\n0x10");
        assertEquals(DataType.STRING, type(table, "v"));
        assertEquals(list("0xFF", "0x10"), column(table, "v"));
    }

    @Test
    void testAnExplicitNarrowIntegerSchemaFailsOnOverflow() {
        final var int8 = CSVOptions.builder().schema(schema(Field.of("v", DataType.INT8, false))).build();
        final var error = attempt(int8, "v\n300").error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertEquals("Column \"v\": value 300 out of range for the declared int8 schema type", error.message());
        final var int16 = CSVOptions.builder().schema(schema(Field.of("v", DataType.INT16, false))).build();
        assertEquals(Kind.CORRUPT, attempt(int16, "v\n40000").error().kind());
        final var ok = read(int16, "v\n123");
        assertEquals(DataType.INT16, type(ok, "v"));
        assertEquals(123L, ok.row(0).get("v"));
    }

    @Test
    void testAnExplicitDecimalSchemaKeepsItsScale() {
        final var decimal = Field.of("v", DataType.DECIMAL, false).withDecimal(10, 2);
        final var table = read(CSVOptions.builder().schema(schema(decimal)).build(), "v\n1\n2.25");
        assertEquals(2, table.schema().field("v").orElseThrow().scale());
        assertEquals(List.of("1.00", "2.25"), text(table, "v"));
        assertEquals(list(BigInteger.valueOf(100), BigInteger.valueOf(225)), column(table, "v"));
    }

    // sparse columns and empty cells

    @Test
    void testAValueNeedingMoreScaleThanTheDecimalIsCorrupt() {
        final var decimal = Field.of("v", DataType.DECIMAL).withDecimal(10, 1);
        assertEquals(Kind.CORRUPT, attempt(CSVOptions.builder().schema(schema(decimal)).build(), "v\n1.25").error()
                .kind());
    }

    @Test
    void testADecimalPastDoublePrecisionKeepsItsDigits() throws URISyntaxException {
        final var path = Path.of(Objects.requireNonNull(CSVReaderTests.class.getResource("decimal.csv")).toURI())
                .toString();
        final var table = new CSVReader(CSVOptions.defaults()).read(new LocalStorage(), Location.file(path),
                ScanOptions.defaults()).value();
        final var field = table.schema().field("v").orElseThrow();
        assertEquals(DataType.DECIMAL, field.type());
        assertEquals(2, field.scale());
        assertEquals("12345678901234567.25", table.row(1).get("v").toString());
        try (final var engine = SQLEngine.open(EngineOptions.builder().external(true).build()).value()) {
            assertEquals(List.of(List.of(2L)), values(engine, "SELECT id FROM '" + path
                    + "' WHERE v = 12345678901234567.25"));
            assertEquals(List.of(List.of("1.00"), List.of("12345678901234567.25"), List.of("0.10")), values(engine,
                    "SELECT CAST(v AS VARCHAR) FROM '" + path + "' ORDER BY id"));
        }
    }

    @Test
    void testInferenceTakesTheScaleFromTheDigits() {
        final var table = read("v\n1\n12345678901234567.25\n99999999999999999999.5\n1e2\n");
        final var field = table.schema().field("v").orElseThrow();
        assertEquals(DataType.DECIMAL, field.type());
        assertEquals(2, field.scale());
        assertEquals(22, field.precision());
        assertEquals(List.of("1.00", "12345678901234567.25", "99999999999999999999.50", "100.00"), text(table, "v"));
        final var declared = CSVOptions.builder().schema(schema(Field.of("v", DataType.DECIMAL).withDecimal(38, 3)))
                .build();
        assertEquals(List.of("-12345678901234567.250", "0.500", "7.000"), text(read(declared,
                "v\n-12345678901234567.25\n.5\n7.\n"), "v"));
    }

    @Test
    void testAColumnEmptyInTheFirst1000RowsIsNumeric() throws URISyntaxException {
        final var sparse = sparse();
        try (final var engine = SQLEngine.open(EngineOptions.builder().external(true).build()).value()) {
            assertEquals(List.of(List.of(250L)), values(engine, "SELECT MAX(v) FROM '" + sparse + "'"));
            assertEquals(List.of(List.of(250L), List.of(10L), List.of(9L)), values(engine, "SELECT v FROM '" + sparse
                    + "' WHERE v IS NOT NULL ORDER BY v DESC"));
            assertEquals(List.of(List.of(1L)), values(engine, "SELECT COUNT(*) FROM '" + sparse + "' WHERE v > 20"));
            assertEquals(List.of(List.of(1000L)), values(engine, "SELECT COUNT(*) FROM '" + sparse
                    + "' WHERE v IS NULL"));
        }
    }

    // a filtered read reads typed, locale-normalized values

    @Test
    void testSQLAndDataFrameIOReadCsvReportTheSameSchema() throws URISyntaxException {
        final var sparse = sparse();
        final var table = DataFrame.read(new LocalStorage(), Location.file(sparse), CSVOptions.defaults(),
                ScanOptions.defaults()).value().execute().value();
        try (final var engine = SQLEngine.open(EngineOptions.builder().external(true).build()).value()) {
            final var query = engine.execute("SELECT * FROM '" + sparse + "'").value();
            final var types = table.schema().fields().stream().map(Field::type).toList();
            assertEquals(List.of(DataType.INT64, DataType.INT64), types);
            assertEquals(types, query.schema().fields().stream().map(Field::type).toList());
        }
    }

    @Test
    void testAColumnEmptyUpToTheSampleCapIsText(@TempDir final Path directory) throws IOException {
        final var path = directory.resolve("late.csv");
        Files.writeString(path, "id,v\n1,\n2,\n3,7\n");
        final var options = CSVOptions.builder().sample(1).limit(2).build();
        final var table = DataFrame.read(new LocalStorage(), Location.file(path.toString()), options,
                ScanOptions.defaults()).value().execute().value();
        assertEquals(DataType.STRING, table.schema().field("v").orElseThrow().type());
        assertEquals(Arrays.asList(null, null, "7"), table.column("v").value().orElseThrow().values());
    }

    @Test
    void testANumericFilterMatchesTheParsedValue()
            throws URISyntaxException {
        assertEquals(List.of(1L, 2L), ids(RowFilter.compare("amt", FilterOp.GT, 1L), null, null));
        assertEquals(List.of(1L, 3L), ids(RowFilter.compare("big", FilterOp.GT, 100L), null, null));
        assertEquals(List.of(3L), ids(RowFilter.compare("amt", FilterOp.EQ, -0.5), null, null));
    }

    @Test
    void testTheReaderFilterAgreesWithAFilterAfterReading()
            throws URISyntaxException {
        final var cases = List.of(Map.entry(RowFilter.compare("amt", FilterOp.GT, 1L), "amt > 1"),
                Map.entry(RowFilter.compare("big", FilterOp.GT, 100L), "big > 100"),
                Map.entry(RowFilter.compare("big", FilterOp.LE, 1234L), "big <= 1234"));
        for (final var entry : cases) {
            assertEquals(ids(null, null, entry.getValue()), ids(entry.getKey(), null, null), entry.getValue());
        }
    }

    // locale numerics (european)

    @Test
    void testAFilterOnAColumnOutsideTheSelectionIsTypedToo()
            throws URISyntaxException {
        assertEquals(List.of(1L, 3L), ids(RowFilter.compare("big", FilterOp.GT, 100L), List.of("id"), null));
    }

    // temporal

    @Test
    void testCommaDecimalsAndDotThousandsParseAsNumbers() {
        final var table = read(CSVOptions.european(), "price;qty\n1.234,50;3\n9,99;10");
        assertEquals(DataType.FLOAT64, type(table, "price"));
        assertEquals(DataType.INT64, type(table, "qty"));
        assertEquals(list(1234.5, 9.99), column(table, "price"));
        assertEquals(list(3L, 10L), column(table, "qty"));
    }

    @Test
    void testADateFormatInfersAndParsesADateColumn() {
        final var table = read(CSVOptions.builder().date("dd/MM/yyyy").build(), "d\n31/12/2023\n01/06/2024");
        assertEquals(DataType.DATE, type(table, "d"));
        assertEquals(list(Instant.parse("2023-12-31T00:00:00Z"), Instant.parse("2024-06-01T00:00:00Z")),
                column(table, "d"));
    }

    @Test
    void testATimestampFormatParsesDateAndTime() {
        final var table = read(CSVOptions.builder().timestamp("yyyy-MM-dd HH:mm:ss").build(),
                "ts\n2023-01-02 03:04:05");
        assertEquals(DataType.TIMESTAMP, type(table, "ts"));
        assertEquals(list(Instant.parse("2023-01-02T03:04:05Z")), column(table, "ts"));
    }

    @Test
    void testAPatternRejectsAnImpossibleDate() {
        final var table = read(CSVOptions.builder().date("dd/MM/yyyy").build(), "d\n31/02/2023");
        assertEquals(DataType.STRING, type(table, "d"));
    }

    @Test
    void testATwoDigitYearIsInThisCentury() {
        final var table = read(CSVOptions.builder().date("d/M/yy").build(), "d\n5/6/24");
        assertEquals(list(Instant.parse("2024-06-05T00:00:00Z")), column(table, "d"));
    }

    // CSV explicit schema

    @Test
    void testAnISODateAndATimeOfDayReadWithASchema() {
        final var options = CSVOptions.builder().schema(schema(Field.of("d", DataType.DATE),
                Field.of("t", DataType.TIME))).build();
        final var table = read(options, "d,t\n2024-03-05T10:00:00Z,10:30:15");
        assertEquals(list(Instant.parse("2024-03-05T00:00:00Z")), column(table, "d"));
        assertEquals(list(Duration.ofHours(10).plusMinutes(30).plusSeconds(15)), column(table, "t"));
    }

    // CSV typed builder auto-widen

    @Test
    void testAnExplicitSchemaIsUsedAndSkipsInference() {
        final var options = CSVOptions.builder().schema(schema(Field.of("a", DataType.INT64, false),
                Field.of("b", DataType.FLOAT64, false), Field.of("c", DataType.STRING, false))).build();
        final var table = read(options, "a,b,c\n1,2.5,x\n2,3.5,y");
        assertEquals(DataType.INT64, type(table, "a"));
        assertEquals(list(1L, 2L), column(table, "a"));
        assertEquals(list(2.5, 3.5), column(table, "b"));
        assertEquals(list("x", "y"), column(table, "c"));
        assertFalse(table.schema().field("a").orElseThrow().nullable());
    }

    // CSV bad-cell handling

    @Test
    void testInferredIntegerColumnsAreInt64() {
        final var table = read(CSVOptions.builder().sample(2).build(), "n\n1\n2\n300");
        assertEquals(DataType.INT64, type(table, "n"));
        assertEquals(list(1L, 2L, 300L), column(table, "n"));
    }

    @Test
    void testAnUnparseableNumberIsCorruptByDefault() {
        final var error = attempt(int32(true).build(), "n\n1\nabc\n3").error();
        assertEquals(Kind.CORRUPT, error.kind());
        assertEquals("Column \"n\": cannot parse \"abc\" as integer", error.message());
    }

    @Test
    void testAnUnparseableNumberIsNullWhenNullableAndLenient() {
        assertEquals(list(1L, null, 3L), column(read(int32(true).strict(false).build(), "n\n1\nabc\n3"), "n"));
    }

    @Test
    void testAnUnparseableNumberIsCorruptWhenNotNullable() {
        assertEquals(Kind.CORRUPT, attempt(int32(false).strict(false).build(), "n\n1\nabc").error().kind());
    }

    @Test
    void testABadBooleanIsNotSilentlyFalse() {
        final var options = CSVOptions.builder().schema(schema(Field.of("b", DataType.BOOLEAN)));
        assertEquals(Kind.CORRUPT, attempt(options.build(), "b\ntrue\ntru").error().kind());
        assertEquals(list(true, null, false), column(read(options.strict(false).build(), "b\ntrue\ntru\nfalse"),
                "b"));
        assertEquals(list(true, false), column(read(options.build(), "b\n1\n0"), "b"));
        // Even lenient mode errors on a non-nullable column.
        final var required = CSVOptions.builder().schema(schema(Field.of("b", DataType.BOOLEAN, false)))
                .strict(false).build();
        assertEquals(Kind.CORRUPT, attempt(required, "b\ntrue\ntru").error().kind());
    }

    // A NULL in a non-nullable string column breaks the schema the caller gave: INVALID, as Dart has it.
    @Test
    void testANullInANonNullableColumnIsInvalid() {
        final var text = CSVOptions.builder().schema(schema(Field.of("a", DataType.STRING, false),
                Field.of("b", DataType.INT64))).build();
        failsWith(attempt(text, "a,b\nx,1\n,2"), Kind.INVALID, "Column \"a\": a null in a non-nullable column");
    }

    @Test
    void testAnUnparseableDoubleFollowsTheSameRule() {
        final var options = CSVOptions.builder().schema(schema(Field.of("d", DataType.FLOAT64)));
        assertEquals(Kind.CORRUPT, attempt(options.build(), "d\n1.5\nx").error().kind());
        assertEquals(list(1.5, null), column(read(options.strict(false).build(), "d\n1.5\nx"), "d"));
    }

    // control options

    @Test
    void testSkipRowsDropsPreambleBeforeTheHeader() {
        final var table = read(CSVOptions.builder().skipRows(2).build(), "junk1\njunk2\na,b\n1,2\n3,4");
        assertEquals(List.of(Map.of("a", 1L, "b", 2L), Map.of("a", 3L, "b", 4L)), List.of(table.row(0),
                table.row(1)));
    }

    @Test
    void testMaxRowsCapsTheRowCount() {
        assertEquals(2, read(CSVOptions.builder().maxRows(2L).build(), "a\n1\n2\n3\n4").size());
    }

    @Test
    void testColumnNamesNameAHeaderlessFile() {
        final var table = read(CSVOptions.builder().header(false).names(List.of("x", "y")).build(), "1,2\n3,4");
        assertEquals(List.of(Map.of("x", 1L, "y", 2L), Map.of("x", 3L, "y", 4L)), List.of(table.row(0),
                table.row(1)));
    }

    // typeInferenceSampleSize is honoured (text forms; the file forms are in CSVFileTests)

    @Test
    void testAColumnFullInTheSampleButEmptyLaterReadsNull() {
        final var table = read(CSVOptions.builder().sample(2).build(), "n,other\n1,a\n2,b\n,c");
        assertTrue(table.schema().field("n").orElseThrow().nullable());
        assertEquals(list(1L, 2L, null), column(table, "n"));
    }

    @Test
    void testASmallerSampleSizeIsABound() {
        final var body = "v\n" + String.join("\n", Collections.nCopies(20, "1")) + "\n0.5\n";
        assertEquals(Kind.CORRUPT, attempt(CSVOptions.builder().sample(10).build(), body).error().kind());
    }

    // eager reads take every option

    @Test
    void testACustomLineTerminatorWithColumnsFilterAndLimit(@TempDir final Path directory) throws IOException {
        final var path = directory.resolve("in.csv");
        Files.writeString(path, "a,b|1,x|2,y|3,z|");
        final var location = Location.file(path.toString());
        final var options = CSVOptions.builder().terminator("|").build();
        final var columns = ScanOptions.builder().projection(List.of("a")).build();
        assertEquals(List.of(Map.of("a", 1L), Map.of("a", 2L), Map.of("a", 3L)),
                DataFrame.read(new LocalStorage(), location, options, columns).value().rows().value());
        final var filtered = ScanOptions.builder().filter(RowFilter.compare("a", FilterOp.GE, 2L)).limit(1).build();
        assertEquals(List.of(Map.of("a", 2L, "b", "y")),
                DataFrame.read(new LocalStorage(), location, options, filtered).value().rows().value());
    }

    // a filtered read reads only the header and sample for its schema

    @Test
    @Timeout(60)
    void testAFilteredReadCsvReadsOnlyTheHeaderAndSampleForItsSchema() {
        // Any read past the second fails, so only a read of the whole file meets the fault.
        final var reads = new AtomicInteger();
        final var limit = new AtomicInteger(2);
        final var storage = new MemoryStorage((operation, location) -> operation == Fault.Operation.READ
                && reads.incrementAndGet() > limit.get()
                        ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "read past the sample"), false))
                        : Optional.empty());
        final var location = Location.parse("mem://csv/late.csv").value();
        final var output = storage.create(location).value();
        final var body = new StringBuilder("id,v\n");
        for (var i = 0; i < 100000; i++) {
            body.append(i).append(",1\n");
        }
        output.write(body.toString().getBytes(StandardCharsets.UTF_8)).value();
        output.commit().value();
        final var frame = DataFrame.read(storage, location, CSVOptions.defaults(),
                ScanOptions.builder().filter(RowFilter.compare("id", FilterOp.LT, -1L)).build()).value();
        assertEquals(Optional.of(List.of("id", "v")), frame.columns());
        // The terminal reads the whole file.
        reads.set(0);
        limit.set(1 << 30);
        assertEquals(0L, frame.count().value());
    }

    // With the schema read without the filter, a filtered column the file lacks is still INVALID when the frame is
    // made.
    @Test
    void testAFilterOnAColumnTheFileLacksIsInvalidWhenTheFrameIsMade(@TempDir final Path directory)
            throws IOException {
        final var path = directory.resolve("f.csv");
        Files.writeString(path, "id,name\n1,a\n2,b\n");
        final var result = DataFrame.read(new LocalStorage(), Location.file(path.toString()), CSVOptions.defaults(),
                ScanOptions.builder().filter(RowFilter.compare("nope", FilterOp.EQ, 1L)).build());
        assertEquals(Kind.INVALID, result.error().kind());
        assertEquals("CSV filter references unknown column \"nope\" (the file has: id, name)",
                result.error().message());
    }
}
