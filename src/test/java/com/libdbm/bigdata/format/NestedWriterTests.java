package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.avro.AvroWriter;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A writer given a malformed nested schema, or values its nested fields do not describe, fails with
 * {@link Kind#INVALID} naming the column and the form, never with raw exception text, and leaves nothing behind.
 * Ported from Dart's {@code nested_writers_test.dart}.
 */
class NestedWriterTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    // Raw exception text, which no writer's message holds.
    private static final Pattern RAW = Pattern.compile("Exception|ClassCast|NullPointer|IndexOutOfBounds|"
            + "NoSuchElement|IllegalState|IllegalArgument|cannot be cast|is null");

    private static final List<String> FORMATS = List.of("Parquet", "Arrow", "Avro", "CSV", "JSON", "Delta", "Iceberg");

    private static final Field KEY = Field.of("key", DataType.STRING, false);
    private static final Field VALUE = Field.of("value", DataType.INT64);

    private static Field map(final Field key, final Field value) {
        return Field.nested("x", DataType.MAP, List.of(Field.nested("entries", DataType.STRUCT, List.of(key, value))
                .withNullable(false)));
    }

    private static Field field(final String name, final DataType type, final Field... children) {
        return Field.nested(name, type, List.of(children));
    }

    private static Map<Object, Object> entries(final Object key, final Object value) {
        final var out = new HashMap<Object, Object>();
        out.put(key, value);
        return out;
    }

    // `table` written as `format` to a file or table under `directory`.
    private static Result<?, ErrorDetails> write(final String format, final Table table, final Path directory) {
        final var path = directory.resolve("t").toString();
        return switch (format) {
            case "Parquet" -> new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path
                    + ".parquet"), table);
            case "Arrow" -> new ArrowWriter(ArrowOptions.defaults()).write(LOCAL, Location.file(path + ".arrow"),
                    table);
            case "Avro" -> new AvroWriter(AvroOptions.defaults()).write(LOCAL, Location.file(path + ".avro"), table);
            case "CSV" -> new CSVWriter(CSVOptions.defaults()).write(LOCAL, Location.file(path + ".csv"), table);
            case "JSON" -> new JSONWriter(JSONOptions.defaults()).write(LOCAL, Location.file(path + ".json"), table);
            case "Delta" -> new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(path + ".delta"),
                    table);
            case "Iceberg" -> new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, Location.file(path + ".ice"),
                    table);
            default -> throw new IllegalArgumentException(format);
        };
    }

    private static Table table(final Field field, final Object value) {
        final var row = new HashMap<String, Object>();
        row.put(field.name(), value);
        return Table.rows("t", List.of(row), new Schema(List.of(field))).value();
    }

    private static boolean text(final String format) {
        return format.equals("CSV") || format.equals("JSON");
    }

    // Each case: its name, field, the value of the column's one row, the column the message names and its rule.
    private static List<Object[]> malformed() {
        final var struct = field("element", DataType.STRUCT, Field.of("a", DataType.INT64));
        final var members = new LinkedHashMap<String, Object>();
        members.put("a", 1L);
        members.put("b", 2L);
        return List.of(
                new Object[]{"a LIST with no element", field("x", DataType.LIST), List.of(1L), "x",
                        "a LIST has one element field, and it has 0"},
                new Object[]{"a LIST with two elements", field("x", DataType.LIST, Field.of("a", DataType.INT64),
                        Field.of("b", DataType.INT64)), List.of(1L), "x", "a LIST has one element field, and it has 2"},
                new Object[]{"a MAP of a key and a value without the entries STRUCT", field("x", DataType.MAP, KEY,
                        VALUE), Map.of("a", 1L), "x", "a MAP has one entries STRUCT of a key and a value"},
                new Object[]{"a MAP with no children", field("x", DataType.MAP), Map.of("a", 1L), "x",
                        "a MAP has one entries STRUCT of a key and a value"},
                new Object[]{"a MAP whose entries STRUCT has a key alone", field("x", DataType.MAP, Field.nested(
                        "entries", DataType.STRUCT, List.of(KEY)).withNullable(false)), Map.of("a", 1L), "x",
                        "a MAP has one entries STRUCT of a key and a value"},
                new Object[]{"a MAP whose key is a LIST", map(field("key", DataType.LIST, Field.of("element",
                        DataType.INT64)).withNullable(false), VALUE), Map.of(List.of(1L), 1L), "x",
                        "a MAP key is a scalar, and its key is a LIST"},
                new Object[]{"a LIST inside a STRUCT with no element", field("x", DataType.STRUCT, field("a",
                        DataType.LIST)), Map.of("a", List.of(1L)), "x.a", "a LIST has one element field"},
                new Object[]{"a STRUCT member of the wrong type", field("x", DataType.STRUCT, Field.of("a",
                        DataType.INT64)), Map.of("a", "text"), "x.a", "it is INT64, and row 0 holds 'text'"},
                new Object[]{"a STRUCT value with a member the field lacks", field("x", DataType.STRUCT, Field.of(
                        "a", DataType.INT64)), members, "x",
                        "row 0 holds the member 'b', which the STRUCT does not have"},
                new Object[]{"a LIST element of the wrong type", field("x", DataType.LIST, Field.of("element",
                        DataType.INT64)), List.of("text"), "x.element", "it is INT64, and row 0 holds 'text'"},
                new Object[]{"a LIST of STRUCTs holding numbers", field("x", DataType.LIST, struct), List.of(1L, 2L),
                        "x.element", "it is STRUCT, and row 0 holds 1"},
                new Object[]{"a MAP key of the wrong type", map(Field.of("key", DataType.INT64, false), VALUE), Map.of(
                        "a", 1L), "x.key", "it is INT64, and row 0 holds 'a'"},
                new Object[]{"a MAP value of the wrong type", map(KEY, VALUE), Map.of("a", "text"), "x.value",
                        "it is INT64, and row 0 holds 'text'"});
    }

    static Stream<Arguments> refusals() {
        final var out = new ArrayList<Arguments>();
        for (final var format : FORMATS) {
            for (final var each : malformed()) {
                // A text writer writes an untyped MAP's entries as they are.
                if (text(format) && each[0].equals("a MAP with no children")) {
                    continue;
                }
                final var row = new ArrayList<>(Arrays.asList(each));
                row.addFirst(format);
                out.add(Arguments.of(row.toArray()));
            }
        }
        return out.stream();
    }

    private static void refused(final Result<?, ErrorDetails> result, final String format, final String column,
            final String rule) {
        assertFalse(result.ok(), "expected a refusal");
        assertEquals(Kind.INVALID, result.error().kind(), result.error().message());
        final var message = result.error().message();
        assertTrue(message.startsWith(format + " cannot write column \"" + column + "\": "), message);
        assertTrue(message.contains(rule), message);
        assertFalse(RAW.matcher(message).find(), message);
    }

    private static void left(final Path directory) {
        assertEquals(0, Objects.requireNonNull(new File(directory.toString()).list()).length,
                "nothing is left where the write would have been");
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("refusals")
    void testRefusesAMalformedNestedColumn(final String format, final String name, final Field field,
            final Object value, final String column, final String rule, @TempDir final Path directory) {
        refused(write(format, table(field, value), directory), format, column, rule);
        left(directory);
    }

    @ParameterizedTest
    @ValueSource(strings = {"Parquet", "Arrow", "Avro", "CSV", "JSON", "Delta", "Iceberg"})
    void testAnUntypedMapIsWrittenAsTextAndRefusedElsewhere(final String format, @TempDir final Path directory) {
        final var values = new LinkedHashMap<String, Object>();
        values.put("a", 1L);
        values.put("b", "text");
        final var result = write(format, table(field("x", DataType.MAP), values), directory);
        if (text(format)) {
            assertTrue(result.ok(), () -> result.error().message());
        } else {
            refused(result, format, "x", "a MAP has one entries STRUCT of a key and a value");
        }
    }

    // Parquet has no group of no fields, and Delta and Iceberg write Parquet; Arrow, Avro, CSV and JSON have a
    // STRUCT of none.
    @ParameterizedTest
    @ValueSource(strings = {"Parquet", "Arrow", "Avro", "CSV", "JSON", "Delta", "Iceberg"})
    void testAStructWithNoFields(final String format, @TempDir final Path directory) {
        final var result = write(format, table(field("x", DataType.STRUCT), Map.of()), directory);
        if (Set.of("Parquet", "Delta", "Iceberg").contains(format)) {
            refused(result, format, "x", "a " + format + " STRUCT has at least one field, and it has none");
        } else {
            assertTrue(result.ok(), () -> result.error().message());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"Parquet", "Arrow", "Avro", "CSV", "JSON", "Delta", "Iceberg"})
    void testWritesAMapWhoseKeyFieldIsDeclaredNullable(final String format, @TempDir final Path directory) {
        final var result = write(format, table(map(Field.of("key", DataType.STRING), VALUE), Map.of("a", 1L)),
                directory);
        assertTrue(result.ok(), () -> result.error().message());
    }

    @ParameterizedTest
    @ValueSource(strings = {"Parquet", "Arrow", "Avro", "CSV", "JSON", "Delta", "Iceberg"})
    void testWritesAWellFormedMapListAndStruct(final String format, @TempDir final Path directory) {
        final var row = new HashMap<String, Object>();
        row.put("m", Map.of("a", 1L));
        row.put("l", Arrays.asList(1L, null));
        row.put("s", Map.of("a", 2L));
        final var table = Table.rows("t", List.of(row), new Schema(List.of(map(KEY, VALUE).withName("m"), field("l",
                DataType.LIST, Field.of("element", DataType.INT64)),
                field("s", DataType.STRUCT, Field.of("a",
                        DataType.INT64)))))
                .value();
        final var result = write(format, table, directory);
        assertTrue(result.ok(), () -> result.error().message());
    }

    @Test
    void testRefusesAMalformedFieldOnAStreamedArrowWrite(@TempDir final Path directory) {
        final var result = new ArrowWriter(ArrowOptions.defaults()).open(LOCAL, Location.file(directory.resolve(
                "t.arrow").toString()), new Schema(List.of(field("x", DataType.LIST))));
        refused(result, "Arrow", "x", "a LIST has one element field");
        left(directory);
    }

    @Test
    void testRefusesAMalformedFieldOnAStreamedParquetWrite(@TempDir final Path directory) {
        final var result = new ParquetWriter(ParquetOptions.defaults()).open(LOCAL, Location.file(directory.resolve(
                "t.parquet").toString()), new Schema(List.of(field("x", DataType.MAP))));
        refused(result, "Parquet", "x", "a MAP has one entries STRUCT");
        left(directory);
    }

    // Dart's writers refuse a MAP holding a NULL key; here the table refuses it first, so no writer is given one.
    @Test
    void testATableRefusesAMapHoldingANullKey() {
        final var row = new HashMap<String, Object>();
        row.put("x", entries(null, 1L));
        final var result = Table.rows("t", List.of(row), new Schema(List.of(map(KEY, VALUE))));
        assertFalse(result.ok());
        assertEquals(Kind.INVALID, result.error().kind());
    }

    @Test
    void testRefusesAMalformedFieldOnADeltaStream(@TempDir final Path directory) {
        final var result = new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, Location.file(directory.resolve("t")
                .toString()), new Schema(List.of(field("x", DataType.LIST))), Stream.empty());
        refused(result, "Delta", "x", "a LIST has one element field, and it has 0");
    }

    @Test
    void testRefusesAMalformedFieldOnAnIcebergStream(@TempDir final Path directory) {
        final var result = new IcebergWriter(IcebergOptions.defaults()).write(LOCAL, Location.file(directory.resolve(
                "t").toString()), new Schema(List.of(field("x", DataType.LIST))), Stream.empty());
        refused(result, "Iceberg", "x", "a LIST has one element field, and it has 0");
    }
}
