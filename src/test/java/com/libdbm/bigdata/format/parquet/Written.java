package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Version;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;

/**
 * The tables the Parquet tests write with {@link ParquetWriter} before reading. The files under {@code written/} are
 * the reference writer's output for the same tables and options, which {@code WriterTests} compares byte for
 * byte, the version the footer names aside ({@link #reference(byte[])}).
 */
final class Written {

    /**
     * The schema of {@link #nestedStream}'s batches.
     */
    static final Schema NESTED = new Schema(List.of(Field.of("id", DataType.INT64), tags("tags")));
    /**
     * The schema of {@link #stream}'s batches.
     */
    static final Schema STREAMED = new Schema(List.of(Field.of("a", DataType.INT64, true),
            Field.of("b", DataType.FLOAT64, false)));
    /**
     * The reference writer's version, which the footers of the files it wrote name.
     */
    static final String REFERENCE = "3.0.0";

    private Written() {
    }

    /**
     * Every written file, as written, before {@link #malformed} and {@link #overstated} edit it.
     */
    static List<Case> files() {
        final var none = ParquetOptions.builder().compression(ParquetCompression.NONE).checksums(false).build();
        final var store = ParquetOptions.builder().rows(300).build();
        return List.of(new Case("cap.parquet", ids(1000), ParquetOptions.defaults()),
                new Case("flat.parquet", flat(), ParquetOptions.defaults()),
                new Case("pages.parquet", pages(), ParquetOptions.defaults()),
                new Case("sample.parquet", sample(), ParquetOptions.defaults()),
                new Case("booleans.parquet", booleans(), ParquetOptions.defaults()),
                new Case("plain.parquet", plain(), ParquetOptions.defaults()),
                new Case("malformed.parquet", text(), none),
                new Case("store.parquet", store(1000), store),
                new Case("store10.parquet", store(10), store),
                new Case("overstated.parquet", numbers(), ParquetOptions.defaults()));
    }

    /**
     * The files under {@code written/plain/}: uncompressed, so the bytes do not depend on the codec library. The
     * stream file is written through a {@link ParquetWriter.Sink}, by {@link #stream}.
     */
    static List<Case> plains() {
        final var none = ParquetOptions.builder().compression(ParquetCompression.NONE).build();
        return List.of(new Case("flat.parquet", flat(), none), new Case("sample.parquet", sample(), none),
                new Case("plain.parquet", plain(), none), new Case("store.parquet", store(1000),
                        none.toBuilder().rows(300).build()),
                new Case("types.parquet", types(), none), new Case("dictionary.parquet", dictionary(), none),
                new Case("options.parquet", ids(300), none.toBuilder().version(2).creator("me").statistics(false)
                        .checksums(false).rows(128).build()),
                new Case("empty.parquet", ids(0), none));
    }

    /**
     * The files under {@code written/plain/nested/}: nested tables, uncompressed, as the reference script writes
     * them. The stream file is written through a {@link ParquetWriter.Sink}, by
     * {@link #nestedStream}.
     */
    static List<Case> nesteds() {
        final var none = ParquetOptions.builder().compression(ParquetCompression.NONE).build();
        final var options = none.toBuilder().version(2).rows(3).statistics(false).checksums(false).creator("me")
                .build();
        final var cases = new ArrayList<Case>();
        for (final var file : nested()) {
            cases.add(new Case(file.name(), file.table(), none));
        }
        cases.add(new Case("nostats.parquet", requiredStruct(), none.toBuilder().statistics(false).build()));
        cases.add(new Case("collide.parquet", collide(), none));
        cases.add(new Case("types.parquet", kinds(), none));
        cases.add(new Case("big.parquet", big(), none));
        cases.add(new Case("options.parquet", options(), options));
        cases.add(new Case("empty.parquet", nested(List.of(tags("tags"), lookup()), List.of(List.of(), List.of()),
                true), none));
        return List.copyOf(cases);
    }

    /**
     * The nested tables the reader tests write with {@link ParquetWriter}, with the default options.
     */
    static List<Case> nested() {
        final var defaults = ParquetOptions.defaults();
        final var item = Field.of("item", DataType.INT64);
        final var tags500 = new ArrayList<Object>();
        for (var i = 0L; i < 500; i++) {
            tags500.add(list(i, i + 1, i + 2));
        }
        final var tags5 = new ArrayList<Object>();
        for (var i = 0L; i < 5; i++) {
            tags5.add(list(i, i + 1));
        }
        return List.of(new Case("required_struct.parquet", requiredStruct(), defaults),
                new Case("required_list.parquet", nested(List.of(Field.nested("l", DataType.LIST,
                        List.of(Field.of("element", DataType.INT64, false))).withNullable(false)),
                        List.of(list(list(1L, 2L), list(3L), list(4L, 5L, 6L))), false), defaults),
                new Case("scalars.parquet", scalars(), defaults),
                new Case("list_list.parquet", nested(List.of(Field.nested("ll", DataType.LIST,
                        List.of(Field.nested("element", DataType.LIST, List.of(item))))),
                        List.of(list(list(list(1L, 2L), list(3L)), list(list()), null,
                                list(list(4L), list(5L, 6L)))),
                        true), defaults),
                new Case("struct_list.parquet", nested(List.of(Field.nested("s", DataType.STRUCT,
                        List.of(Field.of("x", DataType.INT64), tags("tags")))),
                        List.of(list(map("x", 1L, "tags", list(1L, 2L)), map("x", 2L, "tags", list()))), true),
                        defaults),
                new Case("list_struct.parquet", nested(List.of(Field.nested("ls", DataType.LIST,
                        List.of(Field.nested("element", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                                Field.of("b", DataType.STRING)))))),
                        List.of(list(list(map("a", 1L, "b", "x"), map("a", 2L, "b", null)), list())), true),
                        defaults),
                new Case("map_struct.parquet", nested(List.of(Field.nested("m", DataType.MAP, List.of(
                        Field.nested("key_value", DataType.STRUCT, List.of(Field.of("key", DataType.STRING, false),
                                Field.nested("value", DataType.STRUCT, List.of(Field.of("a", DataType.INT64)))))
                                .withNullable(false)))),
                        List.of(list(map("k1", map("a", 1L), "k2", map("a", 2L)), map())), true), defaults),
                new Case("tags500.parquet", nested(List.of(tags("tags")), List.of(tags500), true), defaults),
                new Case("tags5.parquet", nested(List.of(tags("tags")), List.of(tags5), true), defaults),
                new Case("pairs.parquet", nested(List.of(tags("l")), List.of(list(list(1L, 2L), list(3L, 4L),
                        list(5L, 6L))), true), defaults));
    }

    /**
     * A table of one column a field, each holding the values in {@code data}, nullable as {@code nullable}.
     */
    static Table nested(final List<Field> fields, final List<List<?>> data, final boolean nullable) {
        final var columns = new ArrayList<Column>();
        for (var i = 0; i < fields.size(); i++) {
            columns.add(ok(ListColumn.of(fields.get(i).name(), fields.get(i).type(), data.get(i), nullable)));
        }
        return ok(Table.of("t", columns, new Schema(fields)));
    }

    /**
     * A list field named {@code name} of nullable int64 items.
     */
    static Field tags(final String name) {
        return Field.nested(name, DataType.LIST, List.of(Field.of("item", DataType.INT64)));
    }

    /**
     * 'all-required nesting' and 'writeStatistics:false drops stats on nested leaf columns': {@code s.a}, 1 to 8.
     */
    static Table requiredStruct() {
        final var rows = new ArrayList<Object>();
        for (var i = 1L; i <= 8; i++) {
            rows.add(map("a", i));
        }
        return nested(List.of(Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64, false)))
                .withNullable(false)), List.of(rows), false);
    }

    /**
     * 'nested': a list, a struct and a map of scalars.
     */
    static Table scalars() {
        final var map = Field.nested("m", DataType.MAP, List.of(Field.nested("entries", DataType.STRUCT,
                List.of(Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT64)))
                .withNullable(false)));
        return nested(List.of(tags("l"), Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64),
                Field.of("b", DataType.STRING))), map),
                List.of(list(list(1L, 2L, 3L), list(4L), list(), list(5L, 6L)),
                        list(map("a", 1L, "b", "x"), map("a", 2L, "b", "y"), map("a", 3L, "b", null),
                                map("a", 4L, "b", "z")),
                        list(map("k1", 1L, "k2", 2L), map(), map("z", 9L), map("p", 7L))),
                true);
    }

    /**
     * 'a top-level column named like a nested leaf'.
     */
    static Table collide() {
        return table(List.of(longs("id", DataType.INT64, List.of(1L, 2L, 3L), false),
                ok(ListColumn.of("s", DataType.STRUCT, list(map("id", 10L), map("id", null), null)))),
                Field.of("id", DataType.INT64, false),
                Field.nested("s", DataType.STRUCT, List.of(Field.of("id", DataType.INT64))));
    }

    /**
     * A struct of every scalar type, with field ids.
     */
    private static Field struct() {
        return Field.nested("k", DataType.STRUCT, List.of(Field.of("b", DataType.BOOLEAN),
                Field.of("i8", DataType.INT8), Field.of("i16", DataType.INT16),
                Field.of("i32", DataType.INT32).withId(4), Field.of("f32", DataType.FLOAT32),
                Field.of("f64", DataType.FLOAT64), Field.of("s", DataType.STRING, false),
                Field.of("bin", DataType.BINARY), Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP),
                Field.of("t", DataType.TIME), Field.decimal("d9", 9, 2), Field.decimal("d18", 18, 3),
                Field.decimal("d38", 38, 4))).withId(3);
    }

    /**
     * A map of nullable string keys to lists of doubles, with field ids.
     */
    private static Field lookup() {
        return Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT, List.of(
                Field.of("key", DataType.STRING).withId(8),
                Field.nested("value", DataType.LIST, List.of(Field.of("element", DataType.FLOAT64, false)))
                        .withId(9)))
                .withNullable(false))).withId(7);
    }

    /**
     * Every scalar type as a nested leaf, nulls at every level, field ids on nested fields.
     */
    static Table kinds() {
        final var words = Field.nested("w", DataType.LIST, List.of(Field.of("element", DataType.STRING).withId(6)))
                .withNullable(false).withId(5);
        final var first = map("b", true, "i8", -128L, "i16", 32767L, "i32", -2147483648L, "f32", 1.5, "f64",
                Double.NaN, "s", "é", "bin", new byte[]{(byte) 255, 0}, "d", Instant.parse("2021-05-01T00:00:00Z"),
                "ts", Instant.parse("2021-03-15T10:30:15.123456Z"), "t", Duration.ofHours(12), "d9", big("12345"),
                "d18", big("-999999999999999999"), "d38", big("12345678901234567890123456789"));
        final var empty = map("b", null, "i8", null, "i16", null, "i32", null, "f32", null, "f64", null, "s", "",
                "bin", null, "d", null, "ts", null, "t", null, "d9", null, "d18", null, "d38", null);
        final var last = map("b", false, "i8", 5L, "i16", -1L, "i32", 7L, "f32", Double.NEGATIVE_INFINITY, "f64",
                -0.0, "s", "zz", "bin", new byte[0], "d", Instant.parse("1969-12-31T00:00:00Z"), "ts",
                Instant.parse("1900-06-01T00:00:00Z"), "t", Duration.ZERO, "d9", big("-99"), "d18", BigInteger.ONE,
                "d38", big("-1"));
        return nested(List.of(struct(), words, lookup()),
                List.of(list(first, null, empty, last),
                        list(list("a", null, "bb"), list(), list((Object) null), list("日本", "x")),
                        list(map("one", list(1.0, 2.5), "two", null, "three", list()), null, map(),
                                map("inf", list(Double.POSITIVE_INFINITY, Double.NaN)))),
                true);
    }

    /**
     * 20,000 lists of seven booleans: past one page's 131,072 values, so pages end on a record boundary.
     */
    static Table big() {
        final var rows = new ArrayList<Object>();
        for (var i = 0; i < 20000; i++) {
            final var row = new ArrayList<Object>();
            for (var j = 0; j < 7; j++) {
                row.add((i + j) % 3 == 0);
            }
            rows.add(row);
        }
        return nested(List.of(Field.nested("flags", DataType.LIST, List.of(Field.of("element", DataType.BOOLEAN)))),
                List.of(rows), true);
    }

    /**
     * A list and a struct over ten rows, for several row groups under the other options.
     */
    static Table options() {
        final var tags = new ArrayList<Object>();
        final var structs = new ArrayList<Object>();
        for (var i = 0L; i < 10; i++) {
            final var row = new ArrayList<Object>();
            for (var j = 0L; j < i % 3; j++) {
                row.add(i + j);
            }
            tags.add(i % 4 == 0 ? null : row);
            structs.add(i % 5 == 0 ? null : map("b", i % 2 == 0, "i8", i, "i16", -i, "i32", i * 1000));
        }
        final var full = struct();
        return nested(List.of(tags("tags"), full.withChildren(full.children().subList(0, 4))), List.of(tags, structs),
                true);
    }

    /**
     * One batch of the nested stream file: three rows from {@code base}, the second's list null.
     */
    static Table nestedStream(final long base) {
        final var tags = new ArrayList<Object>();
        for (var i = 0L; i < 3; i++) {
            tags.add(i == 1 ? null : list(base, i));
        }
        return ok(Table.of("t", List.of(longs("id", DataType.INT64, List.of(base, base + 1, base + 2), true),
                ok(ListColumn.of("tags", DataType.LIST, tags))), NESTED));
    }

    /**
     * A list of {@code values}, nulls allowed.
     */
    static List<Object> list(final Object... values) {
        return Arrays.asList(values);
    }

    /**
     * A struct or map of {@code pairs} (key, value, ...), in order, nulls allowed.
     */
    static Map<Object, Object> map(final Object... pairs) {
        final var out = new LinkedHashMap<Object, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put(pairs[i], pairs[i + 1]);
        }
        return out;
    }

    /**
     * Every type the flat writer writes, with nulls, extremes, NaN and infinities.
     */
    static Table types() {
        final var f32 = Arrays.asList(0.1, -2.5, Double.NaN, null, Double.POSITIVE_INFINITY, 3.25);
        final var f64 = Arrays.asList(Double.NaN, -0.0, Double.NEGATIVE_INFINITY, 1e300, null, 0.1);
        final List<Object> binary = Arrays.asList(new byte[]{(byte) 255, 0}, new byte[]{1}, null, new byte[0],
                new byte[]{(byte) 128}, new byte[]{1, 2, 3});
        final List<Object> dates = Arrays.asList(Instant.parse("2021-05-01T00:00:00Z"), null,
                Instant.parse("1969-12-31T00:00:00Z"), Instant.EPOCH, Instant.parse("2400-02-29T00:00:00Z"),
                Instant.parse("0001-01-01T00:00:00Z"));
        final List<Object> stamps = Arrays.asList(Instant.parse("2021-03-15T10:30:15.123456Z"), null,
                Instant.parse("1969-12-31T23:59:59.999999Z"), Instant.EPOCH, Instant.parse("2100-01-01T00:00:00Z"),
                Instant.parse("1900-06-01T00:00:00Z"));
        final List<Object> times = Arrays.asList(Duration.ZERO, Duration.ofNanos(86_399_999_999_000L), null,
                Duration.ofNanos(1000), Duration.ofHours(12), Duration.ofMinutes(1));
        final List<Object> d9 = Arrays.asList(big("12345"), big("-99"), null, big("999999999"), big("-999999999"),
                BigInteger.ZERO);
        final List<Object> d18 = Arrays.asList(BigInteger.ONE, null, big("999999999999999999"),
                big("-999999999999999999"), big("-5"), big("77"));
        final List<Object> d38 = Arrays.asList(big("12345678901234567890123456789"), big("-1"), null,
                BigInteger.ZERO, big("-99999999999999999999999999999999999999"), big("256"));
        return table(List.of(ok(BoolColumn.of("b", Arrays.asList(true, null, false, true, true, null))),
                longs("i8", DataType.INT8, Arrays.asList(-128L, 127L, null, 0L, 5L, 5L), true),
                longs("i16", DataType.INT16, Arrays.asList(-32768L, 32767L, 1L, null, 2L, 3L), true),
                longs("i32", DataType.INT32, List.of(-2147483648L, 2147483647L, 7L, 7L, 7L, 7L), false),
                longs("i64", DataType.INT64, Arrays.asList(Long.MIN_VALUE, Long.MAX_VALUE, null, 1L, 2L, 3L), true),
                ok(FloatColumn.of("f32", DataType.FLOAT32, f32)), ok(FloatColumn.of("f64", DataType.FLOAT64, f64)),
                ok(StringColumn.of("s", Arrays.asList("b", "a", null, "é", "", "zz"))),
                ok(ListColumn.of("bin", DataType.BINARY, binary)), ok(ListColumn.of("d", DataType.DATE, dates)),
                ok(ListColumn.of("ts", DataType.TIMESTAMP, stamps)), ok(ListColumn.of("t", DataType.TIME, times)),
                ok(ListColumn.of("d9", DataType.DECIMAL, d9)), ok(ListColumn.of("d18", DataType.DECIMAL, d18)),
                ok(ListColumn.of("d38", DataType.DECIMAL, d38))),
                Field.of("b", DataType.BOOLEAN), Field.of("i8", DataType.INT8), Field.of("i16", DataType.INT16),
                Field.of("i32", DataType.INT32, false).withId(7), Field.of("i64", DataType.INT64),
                Field.of("f32", DataType.FLOAT32), Field.of("f64", DataType.FLOAT64), Field.of("s", DataType.STRING),
                Field.of("bin", DataType.BINARY), Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP),
                Field.of("t", DataType.TIME), Field.decimal("d9", 9, 2), Field.decimal("d18", 18, 3),
                Field.decimal("d38", 38, 4));
    }

    private static BigInteger big(final String text) {
        return new BigInteger(text);
    }

    /**
     * Low-cardinality columns, which take the dictionary, and an int32 column whose deltas wrap.
     */
    static Table dictionary() {
        final var s = new ArrayList<String>();
        final var l = new ArrayList<Long>();
        final var n = new ArrayList<Long>();
        final var one = new ArrayList<Long>();
        final var w = new ArrayList<>(List.of(-2000000000L, 2000000000L, -1999999999L, 1999999998L));
        for (var i = 0; i < 2000; i++) {
            s.add(i % 5 == 0 ? null : "k" + i % 13);
            l.add(i % 9 == 0 ? null : (i % 17) * 1000003L);
            n.add((long) (i % 3) - 1);
            one.add(42L);
            if (i >= 4) {
                w.add(i * 7919L);
            }
        }
        return table(List.of(ok(StringColumn.of("s", s)), longs("l", DataType.INT64, l, true),
                longs("n", DataType.INT32, n, false), longs("one", DataType.INT32, one, false),
                longs("w", DataType.INT32, w, false)),
                Field.of("s", DataType.STRING), Field.of("l", DataType.INT64), Field.of("n", DataType.INT32, false),
                Field.of("one", DataType.INT32, false), Field.of("w", DataType.INT32, false));
    }

    /**
     * The 'streaming concatenates typed row-group slices' batch: 90 rows from {@code base}.
     */
    static Table streamed(final int base) {
        final var a = new ArrayList<Long>();
        final var b = new ArrayList<Double>();
        for (var i = 0; i < 90; i++) {
            a.add(i % 7 == 0 ? null : (long) base + i);
            b.add((base + i) * 0.5);
        }
        return ok(Table.of("t", List.of(longs("a", DataType.INT64, a, true),
                ok(FloatColumn.of("b", DataType.FLOAT64, b, false))), STREAMED));
    }

    static Table table(final List<Column> columns, final Field... fields) {
        return ok(Table.of("t", columns, new Schema(List.of(fields))));
    }

    static IntegerColumn longs(final String name, final DataType type, final List<Long> values,
            final boolean nullable) {
        return ok(IntegerColumn.of(name, type, values, nullable));
    }

    static List<Long> range(final long count) {
        return LongStream.range(0, count).boxed().toList();
    }

    /**
     * {@code id}, int64, 0 to n - 1.
     */
    static Table ids(final int count) {
        return table(List.of(longs("id", DataType.INT64, range(count), false)),
                Field.of("id", DataType.INT64, false));
    }

    static Table flat() {
        final var v = new ArrayList<Double>();
        final var s = new ArrayList<String>();
        for (var i = 0; i < 1000; i++) {
            v.add(i % 7 == 0 ? null : i * 1.5);
            s.add("r" + i);
        }
        return table(List.of(longs("id", DataType.INT64, range(1000), false),
                ok(FloatColumn.of("v", DataType.FLOAT64, v, true)), ok(StringColumn.of("s", s, false))),
                Field.of("id", DataType.INT64, false), Field.of("v", DataType.FLOAT64, true),
                Field.of("s", DataType.STRING, false));
    }

    static Table pages() {
        return table(List.of(longs("k", DataType.INT64, range(5000).stream().map(i -> i * 3 - 1).toList(), false)),
                Field.of("k", DataType.INT64, false));
    }

    /**
     * The 'Parquet writes are crash-safe' and 'projection guard' table: 50 ids and names.
     */
    static Table sample() {
        return table(List.of(longs("id", DataType.INT32, range(50), false),
                ok(StringColumn.of("name", IntStream.range(0, 50).mapToObj(i -> "item_" + i).toList(), false))),
                Field.of("id", DataType.INT32, false), Field.of("name", DataType.STRING, false));
    }

    static Table booleans() {
        final var values = new ArrayList<Boolean>();
        for (var i = 0; i < 1000; i++) {
            values.add(i % 7 == 0 ? null : i % 2 == 0);
        }
        return table(List.of(ok(BoolColumn.of("flag", values))), Field.of("flag", DataType.BOOLEAN));
    }

    static Table plain() {
        final var values = new ArrayList<String>();
        for (var i = 0; i < 3000; i++) {
            values.add(i % 7 == 0 ? null : i % 2 == 0 ? "v" + i : "日本" + i);
        }
        return table(List.of(ok(StringColumn.of("s", values))), Field.of("s", DataType.STRING));
    }

    /**
     * The 'malformed UTF-8' table, before {@link #malformed} edits its bytes.
     */
    static Table text() {
        return table(List.of(ok(StringColumn.of("s", Arrays.asList("ok", "QQQQ", null)))),
                Field.of("s", DataType.STRING));
    }

    /**
     * The 'Parquet read through Storage' table, {@code sample(rows)}.
     */
    static Table store(final int rows) {
        final var names = new ArrayList<String>();
        for (var i = 0; i < rows; i++) {
            names.add(i % 7 == 0 ? null : "n" + i);
        }
        return table(List.of(longs("id", DataType.INT64, range(rows), true), ok(StringColumn.of("name", names))),
                Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, true));
    }

    /**
     * The 'truncation' group's {@code numbers(nullable: nullable)}.
     */
    static Table numbers(final boolean nullable) {
        return table(List.of(longs("i", DataType.INT64, List.of(1L, 2L, 3L, 4L, 5L), nullable),
                ok(FloatColumn.of("d", DataType.FLOAT64, List.of(1.5, 2.5, 3.5, 4.5, 5.5), nullable))),
                Field.of("i", DataType.INT64, nullable), Field.of("d", DataType.FLOAT64, nullable));
    }

    static Table numbers() {
        return numbers(true);
    }

    /**
     * Writes {@code file} to {@code directory} and returns its location: without page indexes, as the reference
     * writer writes none, so the bytes are the reference writer's.
     */
    static Location write(final Path directory, final Case file) {
        final var location = Location.file(directory.resolve(file.name()).toString());
        ok(new ParquetWriter(file.options().toBuilder().indexes(false).build()).write(new LocalStorage(), location,
                file.table()));
        return location;
    }

    /**
     * Writes the written file {@code name} to {@code directory}, edited as the reference script edits it.
     */
    static Location write(final Path directory, final String name) {
        final var file = files().stream().filter(candidate -> candidate.name().equals(name)).findFirst()
                .orElseThrow();
        final var location = write(directory, file);
        final var path = Path.of(location.path());
        if (name.equals("malformed.parquet")) {
            malformed(path);
        } else if (name.equals("overstated.parquet")) {
            overstated(path, 3);
        }
        return location;
    }

    /**
     * Overwrites the first byte of every {@code QQQQ} with an invalid UTF-8 lead byte, as the reference does.
     */
    static void malformed(final Path path) {
        final var bytes = read(path);
        final var marker = "QQQQ".getBytes(StandardCharsets.US_ASCII);
        for (var i = 0; i + marker.length <= bytes.length; i++) {
            if (Arrays.equals(bytes, i, i + marker.length, marker, 0, marker.length)) {
                bytes[i] = (byte) 0xff;
            }
        }
        overwrite(path, bytes);
    }

    /**
     * Overstates the rows of the footer, and the values of every chunk, by {@code extra}, leaving the pages as they
     * are, as the reference script does.
     */
    static void overstated(final Path path, final int extra) {
        final var bytes = read(path);
        final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        final var start = bytes.length - 8 - length;
        final var metadata = FileMetaData.read(new CompactReader(Arrays.copyOfRange(bytes, start, start + length)));
        final var groups = new ArrayList<RowGroup>();
        for (final var group : metadata.groups()) {
            final var chunks = new ArrayList<ColumnChunk>();
            for (final var chunk : group.columns()) {
                final var m = chunk.metadata();
                final var more = new ColumnMetaData(m.type(), m.encodings(), m.path(), m.codec(), m.values() + extra,
                        m.uncompressed(), m.compressed(), m.metadata(), m.dataOffset(), m.indexOffset(),
                        m.dictionaryOffset(), m.statistics(), m.encodingStats(), m.bloomOffset(), m.bloomLength());
                chunks.add(new ColumnChunk(chunk.path(), chunk.offset(), more, chunk.offsetIndexOffset(),
                        chunk.offsetIndexLength(), chunk.columnIndexOffset(), chunk.columnIndexLength(),
                        chunk.encrypted()));
            }
            groups.add(new RowGroup(chunks, group.bytes(), group.rows() + extra, group.sorting(), group.offset(),
                    group.compressed(), group.ordinal()));
        }
        final var edited = new FileMetaData(metadata.version(), metadata.schema(), metadata.rows() + extra, groups,
                metadata.metadata(), metadata.creator(), metadata.orders());
        final var writer = new CompactWriter();
        edited.write(writer);
        final var footer = writer.bytes();
        final var out = ByteBuffer.allocate(start + footer.length + 8).order(ByteOrder.LITTLE_ENDIAN);
        out.put(bytes, 0, start).put(footer).putInt(footer.length).put("PAR1".getBytes(StandardCharsets.US_ASCII));
        overwrite(path, out.array());
    }

    /**
     * {@code bytes}, a file this library wrote, with its footer naming the reference version where it names this
     * library's ({@link Version#VALUE}, in {@code created_by} and {@code writer.version}): the one difference between
     * the bytes the two writers write for the same table and options. Each is a Thrift string, its length a one-byte
     * varint.
     */
    static byte[] reference(final byte[] bytes) {
        final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        final var start = bytes.length - 8 - length;
        var footer = Arrays.copyOfRange(bytes, start, start + length);
        footer = replace(footer, "libbigdata version " + Version.VALUE, "libbigdata version " + REFERENCE);
        footer = replace(footer, Version.VALUE, REFERENCE);
        final var out = ByteBuffer.allocate(start + footer.length + 8).order(ByteOrder.LITTLE_ENDIAN);
        out.put(bytes, 0, start).put(footer).putInt(footer.length).put(bytes, bytes.length - 4, 4);
        return out.array();
    }

    /**
     * {@code data} with the first Thrift string {@code from} (its length byte, then its UTF-8) as {@code to}.
     */
    private static byte[] replace(final byte[] data, final String from, final String to) {
        final var source = string(from);
        for (var i = 0; i + source.length <= data.length; i++) {
            if (Arrays.equals(data, i, i + source.length, source, 0, source.length)) {
                final var target = string(to);
                final var out = new byte[data.length - source.length + target.length];
                System.arraycopy(data, 0, out, 0, i);
                System.arraycopy(target, 0, out, i, target.length);
                System.arraycopy(data, i + source.length, out, i + target.length, data.length - i - source.length);
                return out;
            }
        }
        return data;
    }

    private static byte[] string(final String text) {
        final var utf8 = text.getBytes(StandardCharsets.UTF_8);
        final var out = new byte[utf8.length + 1];
        out[0] = (byte) utf8.length;
        System.arraycopy(utf8, 0, out, 1, utf8.length);
        return out;
    }

    static byte[] read(final Path path) {
        try {
            return Files.readAllBytes(path);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static void overwrite(final Path path, final byte[] bytes) {
        try {
            Files.write(path, bytes);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * One of the reference writer's files: its name under {@code written/}, its table and its options.
     */
    record Case(String name, Table table, ParquetOptions options) {
    }
}
