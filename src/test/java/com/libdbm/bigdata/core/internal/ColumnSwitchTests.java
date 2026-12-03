package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.PrimitiveColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests, from outside {@code core}, that a switch over {@link Column} names all seven classes with no {@code default},
 * and that a {@link PrimitiveColumn} gives the {@code long} it holds.
 */
class ColumnSwitchTests {

    /**
     * The class of {@code column}, by an exhaustive switch with no {@code default}.
     */
    private static String kind(final Column column) {
        return switch (column) {
            case IntegerColumn _ -> "integer";
            case FloatColumn _ -> "float";
            case StringColumn _ -> "string";
            case BoolColumn _ -> "bool";
            case ListColumn _ -> "list";
            case PrimitiveColumn _ -> "primitive";
            case FixedColumn _ -> "fixed";
        };
    }

    @Test
    void testASwitchOverEveryColumnClassNeedsNoDefault() {
        final var table = ok(Table.rows("t", List.of(Map.of("i", 1L, "f", 1.5, "s", "a", "b", true)), new Schema(
                List.of(Field.of("i", DataType.INT64), Field.of("f", DataType.FLOAT64), Field.of("s", DataType.STRING),
                        Field.of("b", DataType.BOOLEAN)))));
        assertEquals(List.of("integer", "float", "string", "bool"),
                table.columns().stream().map(ColumnSwitchTests::kind).toList());
        assertEquals("fixed", kind(ok(FixedColumn.of("x", 2, new byte[]{1, 2}, null))));
    }

    @Test
    void testAPrimitiveColumnGivesTheLongItHolds() {
        final var row = Map.<String, Object>of("d", Instant.parse("1970-01-03T00:00:00Z"),
                "ts", Instant.parse("1970-01-01T00:00:01.000002Z"), "t", Duration.ofMillis(3),
                "m", new BigInteger("12345"));
        final var table = ok(Table.rows("t", List.of(row), new Schema(List.of(Field.of("d", DataType.DATE),
                Field.of("ts", DataType.TIMESTAMP), Field.of("t", DataType.TIME), Field.decimal("m", 10, 2)))));
        final var held = table.columns().stream().map(column -> switch (column) {
            case PrimitiveColumn primitive -> primitive.toLong(0);
            default -> throw new AssertionError(kind(column) + " for " + column.name());
        }).toList();
        assertEquals(List.of(2L, 1_000_002L, 3_000L, 12_345L), held);
    }
}
