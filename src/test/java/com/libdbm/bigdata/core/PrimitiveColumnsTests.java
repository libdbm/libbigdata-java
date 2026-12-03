package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.Results;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Dates, timestamps, times and decimals of up to 18 digits are held as one integer a value, and a column whose values
 * have no integer that gives them back stays boxed. The rows are drawn from a seeded random generator.
 */
class PrimitiveColumnsTests {

    private static final Instant DAY = LocalDate.of(2024, 3, 1).atStartOfDay(ZoneOffset.UTC).toInstant();
    @TempDir
    Path directory;

    /**
     * The four fields: a date, a timestamp, a time and a DECIMAL(18, 3).
     */
    static List<Field> fields() {
        return List.of(Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP), Field.of("t", DataType.TIME),
                Field.decimal("m", 18, 3));
    }

    /**
     * 5000 rows: each value one of a few, or null one time in seven.
     */
    static List<Map<String, Object>> rows() {
        final var random = new Random(88);
        final var dates = new ArrayList<Object>();
        for (var v = 0; v < 30; v++) {
            dates.add(LocalDate.of(1969, 12, 25).plusDays(v * 3L).atStartOfDay(ZoneOffset.UTC).toInstant());
        }
        final var stamps = new ArrayList<Object>();
        for (var v = -10; v < 10; v++) {
            final var micros = v * 98_765_432_101L;
            stamps.add(Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L),
                    Math.floorMod(micros, 1_000_000L) * 1000));
        }
        final var times = new ArrayList<Object>();
        for (var v = 0; v < 24; v++) {
            times.add(Duration.ofHours(v).plusSeconds(v));
        }
        final var decimals = new ArrayList<Object>();
        for (var v = -8; v < 8; v++) {
            decimals.add(BigInteger.valueOf(v * 123_456_789_012_345L));
        }
        final var out = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 5000; i++) {
            final var row = new HashMap<String, Object>();
            row.put("d", some(random, dates));
            row.put("ts", some(random, stamps));
            row.put("t", some(random, times));
            row.put("m", some(random, decimals));
            out.add(row);
        }
        return out;
    }

    private static Object some(final Random random, final List<Object> values) {
        return random.nextInt(7) == 0 ? null : values.get(random.nextInt(values.size()));
    }

    /**
     * The table of the rows under the four fields.
     */
    static Table table(final List<Map<String, Object>> rows) {
        return Table.rows("t", rows, new Schema(fields())).value();
    }

    /**
     * The columns are held as integers.
     */
    @Test
    void testTheColumnsAreHeldAsIntegers() {
        final var rows = rows();
        final var table = table(rows);
        for (final var column : table.columns()) {
            assertInstanceOf(PrimitiveColumn.class, column, column.name());
        }
        // The rows as rows() gives them: a decimal at its field's scale.
        final var expected = new ArrayList<Map<String, Object>>();
        for (final var row : rows) {
            final var copy = new LinkedHashMap<String, Object>();
            for (final var field : fields()) {
                final var value = row.get(field.name());
                copy.put(field.name(), value instanceof BigInteger unscaled ? new Decimal(unscaled, 3) : value);
            }
            expected.add(copy);
        }
        assertEquals(expected, table.rows());
    }

    /**
     * A Parquet read gives the values back.
     */
    @Test
    void testAParquetReadGivesTheValuesBack() {
        final var rows = rows();
        final var table = table(rows);
        final var location = Location.file(directory.resolve("t.parquet").toString());
        final var storage = new LocalStorage();
        Results.ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, location, table));
        final var back = Results.ok(new ParquetReader(ParquetOptions.defaults()).read(storage, location,
                ScanOptions.defaults()));
        for (final var column : back.columns()) {
            assertInstanceOf(PrimitiveColumn.class, column, column.name());
        }
        assertEquals(table.rows(), back.rows());
    }

    /**
     * Grouping on each column gives the reference groups, in memory and spilled.
     */
    @Test
    @Timeout(120)
    void testGroupingOnEachGivesTheReferenceGroups() {
        final var rows = rows();
        final var table = table(rows);
        try (var memory = engine(true); var spilled = engine(false)) {
            Results.ok(memory.register("t", table));
            Results.ok(spilled.register("t", table));
            for (final var field : fields()) {
                final var name = field.name();
                final var want = new HashMap<Object, Long>();
                for (final var row : rows) {
                    want.merge(row.get(name), 1L, Long::sum);
                }
                for (final var engine : List.of(memory, spilled)) {
                    final var result = Results.ok(engine.execute("SELECT " + name + " AS k, COUNT(*) AS c FROM t "
                            + "GROUP BY " + name));
                    final var got = new HashMap<Object, Long>();
                    for (final var row : result.rows()) {
                        // A decimal key reads back as its Decimal.
                        final var key = row.get("k") instanceof Decimal decimal ? decimal.unscaled() : row.get("k");
                        got.put(key, (Long) row.get("c"));
                    }
                    assertEquals(want, got, name);
                }
            }
        }
    }

    /**
     * Sorting on each column and joining on it give what they give over the boxed columns of the
     * same values, in memory and past a spill threshold of 4096 bytes.
     */
    @Test
    @Timeout(120)
    void testSortingAndJoiningOnEachGiveTheBoxedAnswers() {
        final var rows = rows().subList(0, 600);
        final var table = table(rows);
        final var boxed = new ArrayList<Column>();
        for (final var column : table.columns()) {
            boxed.add(ListColumn.of(column.name(), column.type(), column.values()).value());
        }
        final var reference = Table.of("t", boxed, table.schema()).value();
        try (var memory = engine(true); var spilled = engine(false); var plain = engine(true)) {
            Results.ok(memory.register("t", table));
            Results.ok(spilled.register("t", table));
            Results.ok(plain.register("t", reference));
            for (final var field : fields()) {
                final var name = field.name();
                for (final var sql : List.of(
                        "SELECT " + name + " FROM t ORDER BY " + name + " DESC NULLS FIRST",
                        "SELECT a." + name + ", COUNT(*) AS c FROM t a JOIN t b ON a." + name + " = b." + name
                                + " GROUP BY a." + name + " ORDER BY a." + name)) {
                    final var want = Results.ok(plain.execute(sql)).rows();
                    assertEquals(want, Results.ok(memory.execute(sql)).rows(), sql);
                    assertEquals(want, Results.ok(spilled.execute(sql)).rows(), sql + ", spilled");
                }
            }
        }
    }

    /**
     * An engine in memory, or one spilling past a threshold of {@code 4096} bytes, under {@link #directory}.
     */
    private SQLEngine engine(final boolean unbounded) {
        final var options = unbounded
                ? EngineOptions.builder().unbounded(true).directory(directory.resolve("memory")).build()
                : EngineOptions.builder().threshold(4096).directory(directory.resolve("s")).build();
        return Results.ok(SQLEngine.open(options));
    }

    /**
     * Values with no integer that gives them back stay boxed.
     */
    @Test
    void testValuesWithNoIntegerStayBoxed() {
        final var five = LocalDate.of(2024, 1, 1).atTime(5, 0).toInstant(ZoneOffset.UTC);
        final var row = new HashMap<String, Object>();
        row.put("d", five);
        row.put("m", BigInteger.TWO.pow(70));
        final var odd = Table.rows("t", List.of(row),
                new Schema(List.of(Field.of("d", DataType.DATE), Field.decimal("m", 18, 0)))).value();
        for (final var column : odd.columns()) {
            assertInstanceOf(ListColumn.class, column, column.name());
        }
        assertEquals(List.of(five), odd.column("d").value().orElseThrow().values());
    }

    /**
     * A value finer than a microsecond, which the integer would lose, stays boxed (Java's instants hold nanos).
     */
    @Test
    void testAnInstantOrDurationFinerThanAMicrosecondStaysBoxed() {
        final var fine = DAY.plusNanos(1);
        assertInstanceOf(ListColumn.class, Column.of(Field.of("ts", DataType.TIMESTAMP), List.of(fine)).value());
        assertInstanceOf(ListColumn.class,
                Column.of(Field.of("t", DataType.TIME), List.of(Duration.ofNanos(1500))).value());
        assertInstanceOf(PrimitiveColumn.class,
                Column.of(Field.of("t", DataType.TIME), List.of(Duration.ofNanos(1000))).value());
    }

    /**
     * A null in a non-nullable field is refused as the boxed column refuses it.
     */
    @Test
    void testANullInANonNullableFieldIsRefused() {
        final var refused = Column.of(Field.of("d", DataType.DATE, false), Arrays.asList(DAY, null));
        assertEquals(Kind.INVALID, refused.error().kind());
        final var kept = Column.of(Field.of("d", DataType.DATE, false), List.of(DAY)).value();
        assertInstanceOf(PrimitiveColumn.class, kept);
        assertFalse(kept.nullable());
    }

    /**
     * Every operation gives the values the boxed column gives, and keeps the integers.
     */
    @Test
    void testTheOperationsGiveTheBoxedValues() {
        final var values = Arrays.<Object>asList(DAY, null, DAY.plus(Duration.ofDays(-400)), DAY);
        final var column = Column.of(Field.of("d", DataType.DATE), values).value();
        final var boxed = ListColumn.of("d", DataType.DATE, values).value();
        assertInstanceOf(PrimitiveColumn.class, column);
        assertEquals(boxed.values(), column.values());
        assertTrue(column.nulls());
        assertTrue(column.isNull(1));
        assertEquals(values.get(2), column.value(2));
        assertEquals(boxed.slice(1, 3).values(), column.slice(1, 3).values());
        assertInstanceOf(PrimitiveColumn.class, column.slice(1, 3));
        final var picked = column.filter(new int[]{3, 1, 0});
        assertInstanceOf(PrimitiveColumn.class, picked);
        assertEquals(boxed.filter(new int[]{3, 1, 0}).values(), picked.values());
        final var renamed = column.withName("e");
        assertEquals("e", renamed.name());
        assertEquals(column.values(), renamed.values());
        final var joined = Column.concat(List.of(column, column.slice(2))).value();
        assertInstanceOf(PrimitiveColumn.class, joined);
        assertEquals(Column.concat(List.of(boxed, boxed.slice(2))).value().values(), joined.values());
        assertEquals(column, column.cast(DataType.DATE).value());
        assertTrue(column.stats().isEmpty());
        assertEquals(boxed.stats(), column.stats());
    }

    /**
     * The memory of a primitive column: 8 bytes a value and the null bitmap, when there is one.
     */
    @Test
    void testMemoryIsEightBytesAValueAndTheBitmap() {
        final var nullable = Column.of(Field.of("t", DataType.TIME), Arrays.asList(Duration.ZERO, null, null)).value();
        assertEquals(3 * 8 + 1, nullable.memory());
        final var solid = Column.of(Field.of("t", DataType.TIME, false), List.of(Duration.ZERO)).value();
        assertEquals(8, solid.memory());
    }

    /**
     * A decimal rescales, casts from an integer and gives its statistics at the field's scale, as the boxed one.
     */
    @Test
    void testADecimalRescalesCastsAndGivesItsStatistics() {
        final var values = Arrays.<Object>asList(BigInteger.valueOf(150), null, BigInteger.valueOf(-25));
        final var column = Column.of(Field.decimal("m", 10, 2), values).value();
        final var boxed = ListColumn.of("m", DataType.DECIMAL, values).value();
        assertInstanceOf(PrimitiveColumn.class, column);
        // A rescale gives a boxed ListColumn, with the boxed column's values.
        final var rescaled = column.rescale(2, 4);
        assertInstanceOf(ListColumn.class, rescaled);
        assertEquals(boxed.rescale(2, 4).values(), rescaled.values());
        assertEquals(Arrays.asList(BigInteger.valueOf(15_000), null, BigInteger.valueOf(-2_500)), rescaled.values());
        final var table = Table.of("t", List.of(column), new Schema(List.of(Field.decimal("m", 10, 2)))).value();
        assertEquals(boxed.stats(2), table.stats().get("m"));
        assertEquals(-0.25, table.stats().get("m").orElseThrow().min());
        final var wide = Column.of(Field.decimal("m", 18, 0), List.of(BigInteger.valueOf(Long.MAX_VALUE))).value();
        assertInstanceOf(PrimitiveColumn.class, wide);
        assertEquals(List.of(BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TEN)), wide.rescale(0, 1).values());
        final var ints = IntegerColumn.of("i", DataType.INT64, Arrays.asList(7L, null)).value();
        assertInstanceOf(PrimitiveColumn.class, ints.cast(DataType.DECIMAL).value());
        assertEquals(Arrays.asList(BigInteger.valueOf(7), null), ints.cast(DataType.DECIMAL).value().values());
    }

    /**
     * A piece of nulls takes the primitive form in a concat, the form of the other pieces.
     */
    @Test
    void testAPieceOfNullsTakesThePrimitiveFormInAConcat() {
        final var dates = Column.of(Field.of("c", DataType.DATE), List.of(DAY)).value();
        final var nulls = ListColumn.of("c", DataType.NULL, Arrays.asList(null, null)).value();
        final var empty = ListColumn.of("c", DataType.DATE, List.of()).value();
        final var joined = Column.concat(List.of(dates, nulls, empty, dates)).value();
        assertInstanceOf(PrimitiveColumn.class, joined);
        assertEquals(Arrays.asList(DAY, null, null, DAY), joined.values());
    }

    /**
     * The bridge builds a column over integers and reads them back, without copying.
     */
    @Test
    void testTheBridgeBuildsAndReadsTheIntegers() {
        final var access = Internals.access();
        final var data = new long[]{19_783L, 0L};
        final var bitmap = new byte[]{2};
        final var column = access.primitives("d", DataType.DATE, data, bitmap);
        assertTrue(access.primitive(column));
        assertEquals(Arrays.asList(DAY, null), column.values());
        assertSame(access.buffer(column), data);
        assertSame(access.bitmap(column), bitmap);
        assertFalse(access.primitive(ListColumn.of("d", DataType.DATE, List.of(DAY)).value()));
        assertInstanceOf(PrimitiveColumn.class,
                Columns.values("d", DataType.TIMESTAMP, Arrays.asList(DAY, null)).value());
    }
}
