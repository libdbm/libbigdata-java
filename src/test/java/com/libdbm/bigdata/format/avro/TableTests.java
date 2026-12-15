package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Header;
import com.libdbm.bigdata.format.avro.internal.Sink;
import com.libdbm.bigdata.format.avro.internal.Tables;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Avro files as core tables: the mapping of each Avro type and its nullability after DuckDB's
 * {@code read_avro}, projection, the materialization caps, batches, the UNSUPPORTED shapes, and every fixture with a
 * record root read as a table against its records.
 */
class TableTests {

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    private static final ScanOptions ALL = ScanOptions.defaults();

    private static final AvroWriter WRITER = new AvroWriter(AvroOptions.defaults());

    private static final String TYPES = """
            {"type":"record","name":"r","fields":[
              {"name":"b","type":"boolean"},
              {"name":"i","type":"int"},
              {"name":"l","type":"long"},
              {"name":"f","type":"float"},
              {"name":"d","type":"double"},
              {"name":"by","type":"bytes"},
              {"name":"fx","type":{"type":"fixed","name":"four","size":4}},
              {"name":"s","type":"string"},
              {"name":"e","type":{"type":"enum","name":"colour","symbols":["RED","GREEN"]}},
              {"name":"u","type":{"type":"string","logicalType":"uuid"}},
              {"name":"dt","type":{"type":"int","logicalType":"date"}},
              {"name":"tsm","type":{"type":"long","logicalType":"timestamp-millis"}},
              {"name":"tsu","type":{"type":"long","logicalType":"timestamp-micros"}},
              {"name":"ltm","type":{"type":"long","logicalType":"local-timestamp-millis"}},
              {"name":"ltu","type":{"type":"long","logicalType":"local-timestamp-micros"}},
              {"name":"tm","type":{"type":"int","logicalType":"time-millis"}},
              {"name":"tu","type":{"type":"long","logicalType":"time-micros"}},
              {"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
              {"name":"decf","type":{"type":"fixed","name":"wide","size":9,"logicalType":"decimal",
                "precision":20,"scale":4}},
              {"name":"arr","type":{"type":"array","items":"int"}},
              {"name":"m","type":{"type":"map","values":"float"}},
              {"name":"rec","type":{"type":"record","name":"inner","fields":[
                {"name":"x","type":"int"},{"name":"y","type":["null","string"]}]}},
              {"name":"again","type":"inner"},
              {"name":"n","type":"null"},
              {"name":"ni","type":["null","int"]},
              {"name":"in","type":["int","null"]},
              {"name":"one","type":["long"]},
              {"name":"nn","type":["null"]},
              {"name":"nd","type":["null",{"type":"bytes","logicalType":"decimal","precision":5,"scale":1}]},
              {"name":"na","type":["null",{"type":"array","items":["null","int"]}]}
            ]}""";

    private static final Instant DAY = Instant.parse("2024-03-01T00:00:00Z");

    private static final Instant MOMENT = Instant.parse("2024-03-01T12:34:56.789Z");

    private static final Instant MICROS = Instant.parse("2024-03-01T12:34:56.789012Z");

    private static final String LONGS = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"a\",\"type\":\"long\"},"
            + "{\"name\":\"s\",\"type\":\"string\"}]}";
    private static final Instant WHEN = Instant.parse("2024-03-01T12:34:56.789012Z");

    private static Location at(final String file) {
        return ok(Location.parse("mem://test/" + file));
    }

    private static Location write(final Storage storage, final String file, final String schema,
            final List<? extends Map<String, ?>> records) {
        final var location = at(file);
        ok(new AvroWriter(AvroOptions.defaults()).write(storage, location, schema, records));
        return location;
    }

    // A file with no blocks under any schema text, so a root the writer does not take can be read.
    private static Location header(final Storage storage, final String file, final String schema) {
        final var sink = new Sink();
        Header.write(sink, schema, "null", new byte[16]);
        final var location = at(file);
        ok(storage.publish(location, sink.bytes()));
        return location;
    }

    private static Map<String, Object> full(final boolean nulls) {
        final var record = new HashMap<String, Object>();
        record.put("b", true);
        record.put("i", 7);
        record.put("l", 1L << 40);
        record.put("f", 1.5f);
        record.put("d", 2.25);
        record.put("by", new byte[]{1, 2});
        record.put("fx", new byte[]{9, 8, 7, 6});
        record.put("s", "text");
        record.put("e", "GREEN");
        record.put("u", "00000000-0000-0000-0000-000000000001");
        record.put("dt", DAY);
        record.put("tsm", MOMENT);
        record.put("tsu", MICROS);
        record.put("ltm", MOMENT);
        record.put("ltu", MICROS);
        record.put("tm", Duration.ofMillis(45_296_789));
        record.put("tu", Duration.ofNanos(45_296_789_012_000L));
        record.put("dec", new Decimal(BigInteger.valueOf(-12_345), 2));
        record.put("decf", new Decimal(new BigInteger("12345678901234567890"), 4));
        record.put("arr", List.of(1, 2, 3));
        record.put("m", new LinkedHashMap<>(Map.of("k", 0.5f)));
        final var inner = new HashMap<String, Object>();
        inner.put("x", 4);
        inner.put("y", nulls ? null : "why");
        record.put("rec", inner);
        record.put("again", inner);
        record.put("n", null);
        record.put("ni", nulls ? null : 5);
        record.put("in", nulls ? null : 6);
        record.put("one", 8L);
        record.put("nn", null);
        record.put("nd", nulls ? null : new Decimal(BigInteger.valueOf(123), 1));
        final var items = new ArrayList<Integer>();
        items.add(1);
        items.add(null);
        record.put("na", nulls ? null : items);
        return record;
    }

    private static Field field(final String name, final DataType type, final boolean nullable) {
        return Field.of(name, type, nullable);
    }

    /**
     * The name, type and nullability of each of {@code fields}, which these tests compare: a Field's equality covers
     * its children, metadata and decimal precision too.
     */
    private static List<String> shapes(final List<Field> fields) {
        return fields.stream().map(Field::toString).toList();
    }

    private static List<Map<String, Object>> rows(final int count) {
        final var out = new ArrayList<Map<String, Object>>();
        for (var index = 0; index < count; index++) {
            out.add(Map.of("a", (long) index, "s", "row-" + index));
        }
        return out;
    }

    private static List<Result<Table, ErrorDetails>> drain(final Stream<Result<Table, ErrorDetails>> stream) {
        try (stream) {
            return stream.toList();
        }
    }

    static Stream<String> fixtures() {
        return OracleTests.names();
    }

    // A record's value and a table's in one form: integers as Long, floats as Double, decimals unscaled, bytes as
    // hex, to any depth.
    private static Object normal(final Object value) {
        return switch (value) {
            case null -> null;
            case Integer number -> number.longValue();
            case Float number -> number.doubleValue();
            case Decimal decimal -> decimal.unscaled();
            case byte[] bytes -> HexFormat.of().formatHex(bytes);
            case List<?> list -> list.stream().map(TableTests::normal).toList();
            case Map<?, ?> map -> {
                final var out = new LinkedHashMap<Object, Object>();
                map.forEach((key, item) -> out.put(key, normal(item)));
                yield out;
            }
            default -> value;
        };
    }

    private static Field required(final Field field) {
        return field.withNullable(false);
    }

    private static Field list(final String name, final boolean nullable, final Field element) {
        return Field.nested(name, DataType.LIST, List.of(element.withName("element"))).withNullable(nullable);
    }

    private static Field map(final String name, final boolean nullable, final Field key, final Field value) {
        final var pair = required(Field.nested("key_value", DataType.STRUCT, List.of(key.withName("key"),
                value.withName("value"))));
        return Field.nested(name, DataType.MAP, List.of(pair)).withNullable(nullable);
    }

    private static Field struct(final String name, final boolean nullable, final Field... children) {
        return Field.nested(name, DataType.STRUCT, List.of(children)).withNullable(nullable);
    }

    // Every scalar type with an Avro form, then the nested types, each nullable or not as named.
    private static Schema every() {
        final var fields = new ArrayList<Field>();
        for (final var nullable : List.of(false, true)) {
            final var prefix = nullable ? "o_" : "r_";
            for (final var type : List.of(DataType.BOOLEAN, DataType.INT32, DataType.INT64, DataType.FLOAT32,
                    DataType.FLOAT64, DataType.STRING, DataType.BINARY, DataType.DATE, DataType.TIMESTAMP,
                    DataType.TIME)) {
                fields.add(Field.of(prefix + type.label(), type, nullable));
            }
            fields.add(Field.decimal(prefix + "decimal", 10, 2).withNullable(nullable));
        }
        fields.add(Field.of("n", DataType.NULL, true));
        fields.add(list("ints", true, Field.of("e", DataType.INT32, true)));
        fields.add(list("decimals", false, required(Field.decimal("e", 7, 3))));
        fields.add(map("floats", false, Field.of("k", DataType.STRING, false), Field.of("v", DataType.FLOAT32, true)));
        fields.add(struct("outer", true, required(Field.decimal("x", 12, 4)),
                struct("y", true, Field.of("z", DataType.FLOAT32, true),
                        list("w", false, struct("q", false, Field.of("t", DataType.TIME, false))))));
        return new Schema(fields);
    }

    private static Map<String, Object> values(final Schema schema, final boolean nulls) {
        final var row = new LinkedHashMap<String, Object>();
        for (final var field : schema.fields()) {
            final var value = switch (field.type()) {
                case BOOLEAN -> true;
                case INT32 -> (long) Integer.MIN_VALUE;
                case INT64 -> Long.MAX_VALUE;
                case FLOAT32 -> (double) 1.25f;
                case FLOAT64 -> Math.PI;
                case STRING -> "h\u00e9llo";
                case BINARY -> new byte[]{0, 1, -1};
                case DATE -> DAY;
                case TIMESTAMP -> WHEN;
                case TIME -> Duration.ofNanos(45_296_789_012_000L);
                case DECIMAL -> new Decimal(BigInteger.valueOf(-1_234_567), 2);
                default -> null;
            };
            row.put(field.name(), nulls && field.nullable() ? null : value);
        }
        final var ints = new ArrayList<Object>();
        ints.add(1L);
        ints.add(null);
        row.put("ints", nulls ? null : ints);
        row.put("decimals", List.of(BigInteger.valueOf(1500), BigInteger.valueOf(-7)));
        final var floats = new LinkedHashMap<String, Object>();
        floats.put("a", 0.5);
        floats.put("b", null);
        row.put("floats", nulls ? Map.of() : floats);
        final var inner = new LinkedHashMap<String, Object>();
        inner.put("z", nulls ? null : (double) -2.5f);
        inner.put("w", List.of(Map.of("t", Duration.ofSeconds(1))));
        final var outer = new LinkedHashMap<String, Object>();
        outer.put("x", BigInteger.valueOf(123_456));
        outer.put("y", inner);
        row.put("outer", nulls ? null : outer);
        return row;
    }

    // A field as text with every component the mapping carries: Field.equals ignores precision, scale and children.
    private static String describe(final Field field) {
        return field.name() + ":" + field.type() + (field.nullable() ? "?" : "") + "(" + field.precision() + ","
                + field.scale() + ")" + field.children().stream().map(TableTests::describe).toList();
    }

    private static List<String> describe(final Schema schema) {
        return schema.fields().stream().map(TableTests::describe).toList();
    }

    private static Table back(final AvroCodec codec, final Table table) {
        final var storage = new MemoryStorage();
        final var location = at("table.avro");
        ok(new AvroWriter(AvroOptions.builder().codec(codec).build()).write(storage, location, table));
        return ok(READER.read(storage, location, ALL));
    }

    private static void same(final Table expected, final Table actual) {
        assertEquals(describe(expected.schema()), describe(actual.schema()));
        assertEquals(expected.size(), actual.size());
        for (var column = 0; column < expected.width(); column++) {
            for (var row = 0; row < expected.size(); row++) {
                assertEquals(normal(expected.column(column).value(row)), normal(actual.column(column).value(row)),
                        expected.schema().get(column).name() + " row " + row);
            }
        }
    }

    @Test
    void testEachAvroTypeMapsToItsCoreTypeAndNullability() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "types.avro", TYPES, List.of(full(false), full(true)));
        final var schema = ok(READER.schema(storage, location, ALL));
        final var expected = List.of(field("b", DataType.BOOLEAN, false), field("i", DataType.INT32, false),
                field("l", DataType.INT64, false), field("f", DataType.FLOAT32, false),
                field("d", DataType.FLOAT64, false), field("by", DataType.BINARY, false),
                field("fx", DataType.BINARY, false), field("s", DataType.STRING, false),
                field("e", DataType.STRING, false), field("u", DataType.UUID, false),
                field("dt", DataType.DATE, false), field("tsm", DataType.TIMESTAMP, false),
                field("tsu", DataType.TIMESTAMP, false), field("ltm", DataType.TIMESTAMP, false),
                field("ltu", DataType.TIMESTAMP, false), field("tm", DataType.TIME, false),
                field("tu", DataType.TIME, false), field("dec", DataType.DECIMAL, false),
                field("decf", DataType.DECIMAL, false), field("arr", DataType.LIST, false),
                field("m", DataType.MAP, false), field("rec", DataType.STRUCT, false),
                field("again", DataType.STRUCT, false), field("n", DataType.NULL, true),
                field("ni", DataType.INT32, true), field("in", DataType.INT32, true),
                field("one", DataType.INT64, false), field("nn", DataType.NULL, true),
                field("nd", DataType.DECIMAL, true), field("na", DataType.LIST, true));
        assertEquals(shapes(expected), shapes(schema.fields()));
        final var table = ok(READER.read(storage, location, ALL));
        assertEquals(schema, table.schema());
        assertEquals(2, table.size());
    }

    @Test
    void testATimestampFieldHasNoFractionalPrecision() {
        // No unit sets a fractional-seconds precision on the field.
        final var storage = new MemoryStorage();
        final var schema = ok(READER.schema(storage, write(storage, "types.avro", TYPES, List.of(full(false))), ALL));
        assertEquals(Arrays.asList(null, null, null, null), List.of("tsm", "tsu", "ltm", "ltu").stream()
                .map(name -> schema.field(name).orElseThrow().precision()).toList());
    }

    @Test
    void testTheChildrenOfNestedTypesCarryTheirTypesAndNullability() {
        final var storage = new MemoryStorage();
        final var schema = ok(READER.schema(storage, write(storage, "types.avro", TYPES, List.of(full(false))), ALL));
        final var list = schema.field("arr").orElseThrow();
        assertEquals(shapes(List.of(field("element", DataType.INT32, false))), shapes(list.children()));
        final var map = schema.field("m").orElseThrow();
        final var pair = map.children().getFirst();
        assertEquals(field("key_value", DataType.STRUCT, false).toString(), pair.toString());
        assertEquals(shapes(List.of(field("key", DataType.STRING, false), field("value", DataType.FLOAT32, false))),
                shapes(pair.children()));
        final var struct = schema.field("rec").orElseThrow();
        assertEquals(shapes(List.of(field("x", DataType.INT32, false), field("y", DataType.STRING, true))),
                shapes(struct.children()));
        assertEquals(struct.children(), schema.field("again").orElseThrow().children());
        assertEquals(shapes(List.of(field("element", DataType.INT32, true))),
                shapes(schema.field("na").orElseThrow().children()));
    }

    @Test
    void testDecimalsCarryTheirPrecisionAndScale() {
        final var storage = new MemoryStorage();
        final var schema = ok(READER.schema(storage, write(storage, "types.avro", TYPES, List.of(full(false))), ALL));
        final var bytes = schema.field("dec").orElseThrow();
        assertEquals(10, bytes.precision());
        assertEquals(2, bytes.scale());
        final var fixed = schema.field("decf").orElseThrow();
        assertEquals(20, fixed.precision());
        assertEquals(4, fixed.scale());
        final var nullable = schema.field("nd").orElseThrow();
        assertEquals(5, nullable.precision());
        assertEquals(1, nullable.scale());
    }

    @Test
    void testADecimalWithNoScaleHasScaleZero() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "dec.avro", "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":"
                + "\"a\",\"type\":{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":4}}]}",
                List.of(Map.of("a", new Decimal(BigInteger.TEN, 0))));
        final var field = ok(READER.schema(storage, location, ALL)).fields().getFirst();
        assertEquals(4, field.precision());
        assertEquals(0, field.scale());
    }

    @Test
    void testValuesTakeTheFormsOfCoreColumns() {
        final var storage = new MemoryStorage();
        final var table = ok(READER.read(storage, write(storage, "types.avro", TYPES, List.of(full(false),
                full(true))), ALL));
        final var row = table.row(0);
        assertEquals(true, row.get("b"));
        assertEquals(7L, row.get("i"));
        assertEquals(1L << 40, row.get("l"));
        assertEquals(1.5, row.get("f"));
        assertEquals(2.25, row.get("d"));
        assertArrayEquals(new byte[]{1, 2}, (byte[]) row.get("by"));
        assertArrayEquals(new byte[]{9, 8, 7, 6}, (byte[]) row.get("fx"));
        assertEquals("GREEN", row.get("e"));
        assertEquals(UUID.fromString("00000000-0000-0000-0000-000000000001"), row.get("u"));
        assertEquals(DAY, row.get("dt"));
        assertEquals(MOMENT, row.get("tsm"));
        assertEquals(MICROS, row.get("tsu"));
        assertEquals(MOMENT, row.get("ltm"));
        assertEquals(MICROS, row.get("ltu"));
        assertEquals(Duration.ofMillis(45_296_789), row.get("tm"));
        assertEquals(Duration.ofNanos(45_296_789_012_000L), row.get("tu"));
        assertEquals(new Decimal(BigInteger.valueOf(-12_345), 2), row.get("dec"));
        assertEquals(new Decimal(new BigInteger("12345678901234567890"), 4), row.get("decf"));
        assertEquals(BigInteger.valueOf(-12_345), table.column("dec").value().orElseThrow().value(0));
        assertEquals(List.of(1L, 2L, 3L), row.get("arr"));
        assertEquals(Map.of("k", 0.5), row.get("m"));
        final var inner = new LinkedHashMap<String, Object>();
        inner.put("x", 4L);
        inner.put("y", "why");
        assertEquals(inner, row.get("rec"));
        assertEquals(inner, row.get("again"));
        assertEquals(5L, row.get("ni"));
        assertEquals(6L, row.get("in"));
        assertEquals(8L, row.get("one"));
        assertEquals(BigInteger.valueOf(123), table.column("nd").value().orElseThrow().value(0));
        final var items = new ArrayList<Object>();
        items.add(1L);
        items.add(null);
        assertEquals(items, row.get("na"));
        final var nulls = table.row(1);
        for (final var name : List.of("n", "ni", "in", "nn", "nd", "na")) {
            assertNull(nulls.get(name), name);
        }
        inner.put("y", null);
        assertEquals(inner, nulls.get("rec"));
    }

    @Test
    void testANestedDecimalIsHeldUnscaled() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "nested.avro", "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":"
                + "\"a\",\"type\":{\"type\":\"array\",\"items\":{\"type\":\"bytes\",\"logicalType\":\"decimal\","
                + "\"precision\":6,\"scale\":3}}}]}",
                List.of(Map.of("a", List.of(new Decimal(BigInteger.valueOf(1500), 3)))));
        final var table = ok(READER.read(storage, location, ALL));
        assertEquals(List.of(BigInteger.valueOf(1500)), table.column(0).value(0));
        final var element = table.schema().fields().getFirst().children().getFirst();
        assertEquals(6, element.precision());
        assertEquals(3, element.scale());
    }

    @Test
    void testAProjectionReadsItsColumnsInFileOrder() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "types.avro", TYPES, List.of(full(false)));
        final var options = ScanOptions.builder().projection(List.of("s", "i", "rec")).build();
        final var schema = ok(READER.schema(storage, location, options));
        assertEquals(List.of("i", "s", "rec"), schema.names());
        final var table = ok(READER.read(storage, location, options));
        assertEquals(schema, table.schema());
        assertEquals(List.of(7L, "text"), List.of(table.column(0).value(0), table.column(1).value(0)));
        final var batch = drain(READER.batches(storage, location, 10, options));
        assertEquals(schema, ok(batch.getFirst()).schema());
    }

    @Test
    void testAnUnknownProjectedColumnIsInvalid() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "types.avro", TYPES, List.of(full(false)));
        final var options = ScanOptions.builder().projection(List.of("s", "nope", "also")).build();
        failsWith(READER.schema(storage, location, options), Kind.INVALID,
                "Unknown column(s) in projection: nope, also");
        failsWith(READER.read(storage, location, options), Kind.INVALID, "Unknown column(s) in projection: nope");
        final var batches = drain(READER.batches(storage, location, 1, options));
        assertEquals(1, batches.size());
        failsWith(batches.getFirst(), Kind.INVALID, "Unknown column(s) in projection: nope");
    }

    @Test
    void testAProjectionLeavingOutAnUnsupportedUnionReads() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "union.avro", "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                + "{\"name\":\"a\",\"type\":\"long\"},{\"name\":\"u\",\"type\":[\"int\",\"string\"]}]}",
                List.of(Map.of("a", 1L, "u", "x")));
        failsWith(READER.read(storage, location, ALL), Kind.UNSUPPORTED, "Avro column \"u\"");
        final var table = ok(READER.read(storage, location, ScanOptions.builder().projection(List.of("a")).build()));
        assertEquals(1L, table.column(0).value(0));
    }

    @Test
    void testTheRowCapIsALimit() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "rows.avro", LONGS, rows(10));
        failsWith(READER.read(storage, location, ScanOptions.builder().maxRows(9L).build()), Kind.LIMIT,
                "Avro result exceeds maxRows=9");
        assertEquals(10, ok(READER.read(storage, location, ScanOptions.builder().maxRows(10L).build())).size());
        assertEquals(10, ok(READER.read(storage, location, ScanOptions.builder().maxRows(null).build())).size());
    }

    @Test
    void testTheByteCapIsALimitAcrossChunks() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "rows.avro", LONGS, rows(10_000));
        final var whole = ok(READER.read(storage, location, ALL));
        assertEquals(10_000, whole.size());
        assertEquals(rows(10_000).get(9_999).get("s"), whole.column(1).value(9_999));
        failsWith(READER.read(storage, location, ScanOptions.builder().maxBytes(whole.memory()).build()), Kind.LIMIT,
                "Avro result exceeds maxBytes=");
        assertEquals(10_000, ok(READER.read(storage, location, ScanOptions.builder().maxBytes(null).build())).size());
    }

    @Test
    void testTheReaderRecordCapDoesNotApplyToATableRead() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "rows.avro", LONGS, rows(10));
        final var reader = new AvroReader(AvroOptions.builder().records(1L).build());
        assertEquals(10, ok(reader.read(storage, location, ALL)).size());
        failsWith(reader.read(storage, location), Kind.LIMIT, "records=1");
    }

    @Test
    void testTheDecompressedCapAppliesToATableRead() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "rows.avro", LONGS, rows(100));
        final var reader = new AvroReader(AvroOptions.builder().bytes(10L).build());
        failsWith(reader.read(storage, location, ALL), Kind.LIMIT);
        failsWith(drain(reader.batches(storage, location, 10, ALL)).getLast(), Kind.LIMIT);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3, 10, 11, 100})
    void testBatchesHoldAtMostTheSizeTheLastPartial(final int size) {
        final var storage = new MemoryStorage();
        final var location = write(storage, "rows.avro", LONGS, rows(10));
        final var batches = drain(READER.batches(storage, location, size, ALL)).stream().map(result -> ok(result))
                .toList();
        final var sizes = batches.stream().map(Table::size).toList();
        final var expected = new ArrayList<Integer>();
        for (var left = 10; left > 0; left -= size) {
            expected.add(Math.min(size, left));
        }
        assertEquals(expected, sizes);
        final var schema = ok(READER.schema(storage, location, ALL));
        final var values = new ArrayList<Object>();
        for (final var batch : batches) {
            assertEquals(schema, batch.schema());
            values.addAll(batch.column(0).values());
        }
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L), values);
    }

    // Table writes: the core-to-Avro mapping, the inverse of the read's.

    @Test
    void testAnEmptyFileReadsAsAnEmptyTableAndNoBatches() {
        final var storage = new MemoryStorage();
        final var location = write(storage, "empty.avro", LONGS, List.of());
        final var table = ok(READER.read(storage, location, ALL));
        assertEquals(0, table.size());
        assertEquals(List.of(field("a", DataType.INT64, false), field("s", DataType.STRING, false)),
                table.schema().fields());
        assertTrue(drain(READER.batches(storage, location, 5, ALL)).isEmpty());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1})
    void testABatchSizeBelowOneIsInvalid(final int size) {
        final var storage = new MemoryStorage();
        final var location = write(storage, "rows.avro", LONGS, rows(1));
        final var batches = drain(READER.batches(storage, location, size, ALL));
        assertEquals(1, batches.size());
        failsWith(batches.getFirst(), Kind.INVALID, "The batch size must be at least 1: " + size);
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"long\"", "{\"type\":\"map\",\"values\":\"long\"}", "{\"type\":\"array\",\"items\":"
            + "\"long\"}", "[\"null\",\"long\"]", "{\"type\":\"enum\",\"name\":\"e\",\"symbols\":[\"A\"]}"})
    void testANonRecordRootIsUnsupportedForATableRead(final String schema) {
        final var storage = new MemoryStorage();
        final var location = header(storage, "root.avro", schema);
        final var name = switch (schema.charAt(0)) {
            case '"' -> "not long";
            case '[' -> "not union [null, long]";
            default -> "not " + schema.split("\"")[3];
        };
        failsWith(READER.schema(storage, location, ALL), Kind.UNSUPPORTED,
                "Avro schema root must be a record for a table read, " + name);
        failsWith(READER.read(storage, location, ALL), Kind.UNSUPPORTED, name);
        failsWith(drain(READER.batches(storage, location, 1, ALL)).getFirst(), Kind.UNSUPPORTED, name);
    }

    @ParameterizedTest
    @ValueSource(strings = {"[\"int\",\"string\"]", "[\"null\",\"int\",\"string\"]"})
    void testAUnionOtherThanNullAndOneTypeIsUnsupported(final String union) {
        final var storage = new MemoryStorage();
        final var location = header(storage, "union.avro", "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                + "{\"name\":\"u\",\"type\":" + union + "}]}");
        failsWith(READER.schema(storage, location, ALL), Kind.UNSUPPORTED, "Avro column \"u\" is a union [");
        failsWith(READER.read(storage, location, ALL), Kind.UNSUPPORTED, "int, string]");
    }

    @Test
    void testANestedUnsupportedUnionNamesItsColumn() {
        final var storage = new MemoryStorage();
        final var location = header(storage, "nested.avro", "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                + "{\"name\":\"outer\",\"type\":{\"type\":\"array\",\"items\":{\"type\":\"record\",\"name\":\"i\","
                + "\"fields\":[{\"name\":\"v\",\"type\":[\"long\",\"double\"]}]}}}]}");
        failsWith(READER.schema(storage, location, ALL), Kind.UNSUPPORTED,
                "Avro column \"outer\" is a union [long, double]");
    }

    @Test
    void testARecursiveTypeIsUnsupported() {
        final var storage = new MemoryStorage();
        final var location = header(storage, "list.avro", "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                + "{\"name\":\"head\",\"type\":{\"type\":\"record\",\"name\":\"node\",\"fields\":["
                + "{\"name\":\"v\",\"type\":\"long\"},{\"name\":\"next\",\"type\":[\"null\",\"node\"]}]}}]}");
        failsWith(READER.schema(storage, location, ALL), Kind.UNSUPPORTED,
                "Avro column \"head\" has the recursive record node");
    }

    @Test
    void testAReferenceToAnUndeclaredTypeIsCorrupt() {
        final var storage = new MemoryStorage();
        final var location = header(storage, "ref.avro", "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                + "{\"name\":\"a\",\"type\":\"missing\"}]}");
        failsWith(READER.schema(storage, location, ALL), Kind.CORRUPT, "Avro schema: unknown type \"missing\"");
    }

    @Test
    void testFailuresAreErrs() {
        final var storage = new MemoryStorage();
        final var missing = at("none.avro");
        failsWith(READER.schema(storage, missing, ALL), Kind.MISSING);
        failsWith(READER.read(storage, missing, ALL), Kind.MISSING);
        failsWith(drain(READER.batches(storage, missing, 1, ALL)).getFirst(), Kind.MISSING);
        final var bad = new AvroReader(AvroOptions.builder().bytes(-1L).build());
        failsWith(bad.schema(storage, missing, ALL), Kind.INVALID, "AvroOptions.bytes");
        failsWith(bad.read(storage, missing, ALL), Kind.INVALID, "AvroOptions.bytes");
        failsWith(drain(bad.batches(storage, missing, 1, ALL)).getFirst(), Kind.INVALID, "AvroOptions.bytes");
        final var garbage = at("garbage.avro");
        ok(storage.publish(garbage, new byte[]{1, 2, 3, 4, 5}));
        failsWith(READER.read(storage, garbage, ALL), Kind.CORRUPT, "Not an Avro OCF (bad magic)");
    }

    @Test
    void testNullArgumentsThrow() {
        final var storage = new MemoryStorage();
        final var location = at("x.avro");
        assertThrows(NullPointerException.class, () -> READER.schema(null, location, ALL));
        assertThrows(NullPointerException.class, () -> READER.read(storage, null, ALL));
        assertThrows(NullPointerException.class, () -> READER.read(storage, location, null));
        assertThrows(NullPointerException.class, () -> READER.batches(storage, location, 1, null));
    }

    /**
     * Every fixture with a record root reads as a table holding its records; a failing file fails alike.
     */
    @ParameterizedTest
    @MethodSource("fixtures")
    void testEveryFixtureReadsAsATableOfItsRecords(final String name) {
        final var storage = new LocalStorage();
        final var location = Location.file(OracleTests.root().resolve(name).toString());
        final var records = READER.read(storage, location);
        final var table = READER.read(storage, location, ScanOptions.builder().maxRows(null).maxBytes(null).build());
        if (!records.ok()) {
            failsWith(table, records.error().kind());
            return;
        }
        final var read = ok(table);
        final var expected = records.value();
        assertEquals(expected.size(), read.size());
        if (!expected.isEmpty()) {
            assertEquals(List.copyOf(expected.getFirst().keySet()), read.schema().names());
        }
        for (var index = 0; index < expected.size(); index++) {
            final var row = read.row(index);
            for (final var entry : expected.get(index).entrySet()) {
                assertEquals(normal(entry.getValue()), normal(row.get(entry.getKey())), name + " " + entry.getKey());
            }
        }
        final var batches = drain(READER.batches(storage, location, 2, ALL));
        assertEquals(expected.size(), batches.stream().mapToInt(batch -> ok(batch).size()).sum());
        assertFalse(read.schema().fields().isEmpty());
    }

    @Test
    void testTheIcebergManifestEntryMapsItsNestedDataFile() {
        final var storage = new LocalStorage();
        final var location = Location.file(OracleTests.root().resolve("iceberg/pyiceberg_written/metadata/"
                + "f5e707cd-de86-4ece-ad7a-aad1f7334a34-m0.avro").toString());
        final Schema schema = ok(READER.schema(storage, location, ALL));
        assertEquals(field("status", DataType.INT32, false), schema.fields().getFirst());
        assertEquals(field("snapshot_id", DataType.INT64, true), schema.get(1));
        final var file = schema.field("data_file").orElseThrow();
        assertEquals(DataType.STRUCT, file.type());
        assertFalse(file.nullable());
        assertEquals(field("file_path", DataType.STRING, false), file.children().get(1));
    }

    @ParameterizedTest
    @EnumSource(AvroCodec.class)
    void testEveryCoreTypeRoundTripsWithItsNullabilityPrecisionAndScale(final AvroCodec codec) {
        final var schema = every();
        final var table = ok(Table.rows("t", List.of(values(schema, false), values(schema, true)), schema));
        same(table, back(codec, table));
    }

    @ParameterizedTest
    @EnumSource(AvroCodec.class)
    void testAnEmptyTableRoundTrips(final AvroCodec codec) {
        final var table = Table.empty("t", every());
        same(table, back(codec, table));
    }

    @ParameterizedTest
    @EnumSource(AvroCodec.class)
    void testATableOfOnlyNullsRoundTrips(final AvroCodec codec) {
        final var schema = new Schema(every().fields().stream().filter(Field::nullable).toList());
        final var empty = new HashMap<String, Object>();
        final var table = ok(Table.rows("t", List.of(empty, empty, empty), schema));
        same(table, back(codec, table));
        assertEquals(3, table.size());
    }

    @Test
    void testInt8AndInt16WidenToInt() {
        final var schema = new Schema(List.of(Field.of("a", DataType.INT8, false), Field.of("b", DataType.INT16,
                true)));
        final var table = ok(Table.rows("t", List.of(Map.of("a", -128L, "b", 32_767L)), schema));
        final var read = back(AvroCodec.NULL, table);
        assertEquals(List.of(Field.of("a", DataType.INT32, false), Field.of("b", DataType.INT32, true)),
                read.schema().fields());
        assertEquals(Map.of("a", -128L, "b", 32_767L), read.row(0));
    }

    @Test
    void testTheSchemaWrittenIsTheInverseMapping() {
        final var schema = new Schema(List.of(Field.of("a", DataType.INT32, false), Field.of("b", DataType.STRING),
                Field.of("t", DataType.TIMESTAMP, false), Field.of("dt", DataType.DATE, false),
                Field.of("tm", DataType.TIME, false), Field.decimal("d", 9, 3), Field.of("n", DataType.NULL),
                struct("s", false, struct("t", true, Field.of("u", DataType.INT8, false))),
                list("l", false, struct("e", false, Field.of("v", DataType.BOOLEAN, false))),
                map("m", true, Field.of("k", DataType.STRING, false), struct("v", false,
                        Field.of("w", DataType.INT64, false)))));
        final var expected = """
                {"type":"record","name":"record","fields":[\
                {"name":"a","type":"int"},\
                {"name":"b","type":["null","string"]},\
                {"name":"t","type":{"type":"long","logicalType":"timestamp-micros"}},\
                {"name":"dt","type":{"type":"int","logicalType":"date"}},\
                {"name":"tm","type":{"type":"long","logicalType":"time-micros"}},\
                {"name":"d","type":["null",{"type":"bytes","logicalType":"decimal","precision":9,"scale":3}]},\
                {"name":"n","type":"null"},\
                {"name":"s","type":{"type":"record","name":"s","namespace":"record","fields":[\
                {"name":"t","type":["null",{"type":"record","name":"t","namespace":"record.s","fields":[\
                {"name":"u","type":"int"}]}]}]}},\
                {"name":"l","type":{"type":"array","items":{"type":"record","name":"l","namespace":"record",\
                "fields":[{"name":"v","type":"boolean"}]}}},\
                {"name":"m","type":["null",{"type":"map","values":{"type":"record","name":"m","namespace":"record",\
                "fields":[{"name":"w","type":"long"}]}}]}]}""";
        assertEquals(expected, ok(Malformed.capture(() -> Tables.avro(schema))));
    }

    @Test
    void testADecimalWithoutPrecisionIsWrittenWith38And0() {
        final var schema = new Schema(List.of(Field.of("d", DataType.DECIMAL, false)));
        final var table = ok(Table.rows("t", List.of(Map.of("d", new Decimal(BigInteger.TEN, 0))), schema));
        final var field = back(AvroCodec.NULL, table).schema().fields().getFirst();
        assertEquals(38, field.precision());
        assertEquals(0, field.scale());
    }

    @ParameterizedTest
    @ValueSource(strings = {"a b", "1a", "a-b", "\u00e9", "a.b"})
    void testAColumnNameAvroDoesNotAllowIsInvalid(final String name) {
        final var table = Table.empty("t", new Schema(List.of(Field.of(name, DataType.INT64))));
        failsWith(WRITER.bytes(table), Kind.INVALID, "Avro column \"" + name + "\" has the field name \"" + name
                + "\", which is not an Avro name");
    }

    /**
     * A column Avro cannot hold, an interval, is invalid.
     */
    @Test
    void testAColumnAvroCannotHoldIsInvalid() {
        try (var engine = ok(SQLEngine.open(EngineOptions.defaults()))) {
            final var interval = ok(engine.execute("SELECT INTERVAL '1 day' AS i"));
            failsWith(WRITER.bytes(interval), Kind.INVALID, "Column i is interval, which Avro cannot hold");
        }
    }

    @Test
    void testANestedFieldNameAvroDoesNotAllowIsInvalidNamingItsColumn() {
        final var table = Table.empty("t", new Schema(List.of(list("c", false, struct("e", false,
                Field.of("bad name", DataType.INT64, false))))));
        failsWith(WRITER.bytes(table), Kind.INVALID, "Avro column \"c\" has the field name \"bad name\"");
    }

    @Test
    void testAMapWithKeysOtherThanStringsIsInvalid() {
        final var table = Table.empty("t", new Schema(List.of(map("m", false, Field.of("k", DataType.INT64, false),
                Field.of("v", DataType.STRING, true)))));
        failsWith(WRITER.bytes(table), Kind.INVALID, "Avro column \"m\" is a map with int64 keys; Avro map keys are "
                + "strings");
    }

    @ParameterizedTest
    @ValueSource(strings = {"list", "map", "pair"})
    void testAListOrMapWithoutItsChildrenHasNoAvroForm(final String shape) {
        final var field = switch (shape) {
            case "list" -> Field.nested("c", DataType.LIST, List.of());
            case "map" -> Field.nested("c", DataType.MAP, List.of());
            default -> Field.nested("c", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                    List.of(Field.of("key", DataType.STRING, false)))));
        };
        final var table = Table.empty("t", new Schema(List.of(field)));
        failsWith(WRITER.bytes(table), Kind.INVALID, "Avro cannot write column \"c\": " + (shape.equals("list")
                ? "a LIST has one element field, and it has 0" : "a MAP has one entries STRUCT of a key and a value"));
    }

    @Test
    void testATableWriteFailureIsAnErrAndPublishesNothing() {
        final var storage = new MemoryStorage();
        final var location = at("bad.avro");
        final var schema = new Schema(List.of(Field.of("bad name", DataType.INT64)));
        failsWith(WRITER.write(storage, location, Table.empty("t", schema)), Kind.INVALID);
        final var table = Table.empty("t", every());
        failsWith(new AvroWriter(AvroOptions.builder().records(-1L).build()).write(storage, location, table),
                Kind.INVALID, "AvroOptions.records");
        failsWith(READER.read(storage, location, ALL), Kind.MISSING);
    }

    @Test
    void testATableWriteTakesNoNullArgument() {
        final var storage = new MemoryStorage();
        final var location = at("x.avro");
        final var table = Table.empty("t", every());
        assertThrows(NullPointerException.class, () -> WRITER.bytes(null));
        assertThrows(NullPointerException.class, () -> WRITER.write(null, location, table));
        assertThrows(NullPointerException.class, () -> WRITER.write(storage, null, table));
        assertThrows(NullPointerException.class, () -> WRITER.write(storage, location, null));
    }
}
