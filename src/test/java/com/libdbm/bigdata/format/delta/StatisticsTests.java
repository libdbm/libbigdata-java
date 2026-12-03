package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.internal.Files;
import com.libdbm.bigdata.format.delta.internal.Statistics;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Statistics}: each type's bounds against the reference output (the decimal as a number here),
 * accumulation over batches equal to one pass, NaN and infinities never bounds, and both decimal forms read.
 */
class StatisticsTests {

    private static Column integers(final String name, final DataType type, final Long... values) {
        return ok(IntegerColumn.of(name, type, Arrays.asList(values)));
    }

    private static Column floats(final String name, final DataType type, final Double... values) {
        return ok(FloatColumn.of(name, type, Arrays.asList(values)));
    }

    private static Column boxed(final String name, final DataType type, final Object... values) {
        return ok(ListColumn.of(name, type, Arrays.asList(values)));
    }

    private static Instant at(final String text) {
        return Instant.parse(text);
    }

    /**
     * Every type, with nulls, negatives, NaN, the infinities, -0.0, an astral string and nested columns.
     */
    private static Table every() {
        final var columns = List.of(integers("i8", DataType.INT8, 3L, null, -7L),
                integers("i16", DataType.INT16, 300L, -2L, null), integers("i32", DataType.INT32, null, 70000L, -1L),
                integers("i64", DataType.INT64, 9007199254740993L, -5L, 0L),
                floats("f32", DataType.FLOAT32, (double) 0.1f, Double.NaN, -2.5),
                floats("f64", DataType.FLOAT64, Double.POSITIVE_INFINITY, 1.5, Double.NEGATIVE_INFINITY),
                floats("nan", DataType.FLOAT64, Double.NaN, null, Double.NaN),
                floats("z", DataType.FLOAT64, -0.0, 0.0, null),
                ok(BoolColumn.of("b", Arrays.asList(true, null, false))),
                ok(StringColumn.of("s", List.of("！", "😀", "a"))),
                boxed("bin", DataType.BINARY, new byte[]{1}, null, new byte[]{0}),
                boxed("d", DataType.DATE, at("2024-01-15T00:00:00Z"), null, at("1969-12-31T00:00:00Z")),
                boxed("ts", DataType.TIMESTAMP, at("2024-01-15T10:30:00.000007Z"), at("1970-01-01T00:00:00Z"), null),
                boxed("amt", DataType.DECIMAL, BigInteger.valueOf(-150), BigInteger.valueOf(1250), null),
                boxed("st", DataType.STRUCT, Map.of("x", 1L), null, Map.of("x", 2L)),
                boxed("l", DataType.LIST, List.of(1L, 2L), null, List.of(3L)),
                integers("none", DataType.INT64, null, null, null));
        final var schema = new Schema(List.of(Field.of("i8", DataType.INT8), Field.of("i16", DataType.INT16),
                Field.of("i32", DataType.INT32), Field.of("i64", DataType.INT64), Field.of("f32", DataType.FLOAT32),
                Field.of("f64", DataType.FLOAT64), Field.of("nan", DataType.FLOAT64), Field.of("z", DataType.FLOAT64),
                Field.of("b", DataType.BOOLEAN), Field.of("s", DataType.STRING), Field.of("bin", DataType.BINARY),
                Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP), Field.decimal("amt", 10, 2),
                Field.nested("st", DataType.STRUCT, List.of(Field.of("x", DataType.INT64))),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64))),
                Field.of("none", DataType.INT64)));
        return ok(Table.of("t", columns, schema));
    }

    @Test
    void testEachTypesBounds() {
        // The reference add.stats for the same table, but for amt's bounds: numbers here, "-1.50" and "12.50" there.
        assertEquals("{\"numRecords\":3,\"minValues\":{\"i8\":-7,\"i16\":-2,\"i32\":-1,\"i64\":-5,\"f32\":-2.5,"
                + "\"z\":-0.0,\"s\":\"a\",\"d\":\"1969-12-31\",\"ts\":\"1970-01-01T00:00:00.000Z\",\"amt\":-1.50},"
                + "\"maxValues\":{\"i8\":3,\"i16\":300,\"i32\":70000,\"i64\":9007199254740993,"
                + "\"f32\":0.10000000149011612,\"z\":0.0,\"s\":\"😀\",\"d\":\"2024-01-15\","
                + "\"ts\":\"2024-01-15T10:30:00.000007Z\",\"amt\":12.50},\"nullCount\":{\"i8\":1,\"i16\":1,\"i32\":1,"
                + "\"i64\":0,\"f32\":0,\"f64\":0,\"nan\":1,\"z\":1,\"b\":1,\"s\":0,\"bin\":1,\"d\":1,\"ts\":1,"
                + "\"amt\":1,\"none\":3}}", new Statistics().add(every()).json());
    }

    @Test
    void testAccumulationOverBatchesEqualsOnePass() {
        final var table = every();
        for (var split = 0; split <= table.size(); split++) {
            final var batches = new Statistics().add(table.slice(0, split)).add(table.slice(split));
            assertEquals(new Statistics().add(table).json(), batches.json(), "split at " + split);
        }
        final var rows = new Statistics();
        for (var i = 0; i < table.size(); i++) {
            rows.add(table.slice(i, i + 1));
        }
        assertEquals(new Statistics().add(table).json(), rows.json());
    }

    @Test
    void testNoRowsHaveNoBounds() {
        assertEquals("{\"numRecords\":0,\"minValues\":{},\"maxValues\":{},\"nullCount\":{}}",
                new Statistics().json());
        assertEquals("{\"numRecords\":0,\"minValues\":{},\"maxValues\":{},\"nullCount\":{\"i8\":0,\"i16\":0,"
                + "\"i32\":0,\"i64\":0,\"f32\":0,\"f64\":0,\"nan\":0,\"z\":0,\"b\":0,\"s\":0,\"bin\":0,\"d\":0,"
                + "\"ts\":0,\"amt\":0,\"none\":0}}", new Statistics().add(every().slice(0, 0)).json());
    }

    @Test
    void testNaNAndTheInfinitiesAreNeverBounds() {
        final var schema = new Schema(List.of(Field.of("f", DataType.FLOAT64)));
        final var finite = ok(Table.of("t", List.of(floats("f", DataType.FLOAT64, Double.NaN, 1.0, 2.0,
                Double.NaN)), schema));
        assertEquals("{\"numRecords\":4,\"minValues\":{\"f\":1.0},\"maxValues\":{\"f\":2.0},\"nullCount\":{\"f\":0}}",
                new Statistics().add(finite).json());
        // An infinite bound is omitted, never replaced by the largest finite value.
        final var infinite = ok(Table.of("t", List.of(floats("f", DataType.FLOAT64, Double.POSITIVE_INFINITY,
                1.0, Double.NaN)), schema));
        assertEquals("{\"numRecords\":3,\"minValues\":{\"f\":1.0},\"maxValues\":{},\"nullCount\":{\"f\":0}}",
                new Statistics().add(infinite).json());
        final var none = ok(Table.of("t", List.of(floats("f", DataType.FLOAT64, Double.NaN, null)), schema));
        assertEquals("{\"numRecords\":2,\"minValues\":{},\"maxValues\":{},\"nullCount\":{\"f\":1}}",
                new Statistics().add(none).json());
    }

    @Test
    void testBothDecimalFormsAreRead() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.decimal("d", 10, 2)));
        final var table = ok(Table.of("t", List.of(integers("id", DataType.INT64, 1L, 2L),
                boxed("d", DataType.DECIMAL, BigInteger.valueOf(1250), BigInteger.valueOf(99))), schema));
        final var number = new Statistics().add(table).json();
        assertEquals("{\"numRecords\":2,\"minValues\":{\"id\":1,\"d\":0.99},\"maxValues\":{\"id\":2,\"d\":12.50},"
                + "\"nullCount\":{\"id\":0,\"d\":0}}", number);
        // The same statistics with the decimal bounds as strings, as the reference writes them.
        final var text = number.replace("0.99", "\"0.99\"").replace("12.50", "\"12.50\"");
        for (final var stats : List.of(number, text)) {
            final var add = new Add("a.parquet", Map.of(), 1, 0, true, stats, null);
            // The statistics read: the id bounds prune a file that cannot match, and keep one that can.
            assertFalse(Files.mayMatch(add, RowFilter.compare("id", FilterOp.EQ, 100L), schema), stats);
            assertTrue(Files.mayMatch(add, RowFilter.compare("id", FilterOp.EQ, 2L), schema), stats);
            // A decimal bound is judged in either form, exactly.
            assertFalse(Files.mayMatch(add, RowFilter.compare("d", FilterOp.EQ, 500), schema), stats);
            assertTrue(Files.mayMatch(add, RowFilter.compare("d", FilterOp.EQ, 5), schema), stats);
        }
    }
}
