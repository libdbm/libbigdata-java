package com.libdbm.bigdata.core;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DataType#UUID}: values are {@link UUID}s, held in a {@link FixedColumn} from {@link FixedColumn#uuids} or a
 * {@link ListColumn}, ordered as their 16 bytes unsigned. {@code LOW} and {@code HIGH} differ in the sign of their
 * high halves, so {@link UUID#compareTo}, which compares signed, puts them the other way round.
 */
class UUIDTypeTests {

    private static final UUID LOW = UUID.fromString("7fffffff-ffff-ffff-ffff-ffffffffffff");
    private static final UUID HIGH = UUID.fromString("80000000-0000-0000-0000-000000000000");
    private static final UUID MIDDLE = UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7");

    private static byte[] bytes(final UUID value) {
        return ByteBuffer.allocate(16).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array();
    }

    /**
     * {@code values} as a {@link FixedColumn} of UUIDs, a null value a null row.
     */
    private static FixedColumn fixed(final List<UUID> values) {
        final var data = new byte[values.size() * 16];
        final var bitmap = new byte[(values.size() + 7) / 8];
        var nulls = false;
        for (var i = 0; i < values.size(); i++) {
            if (values.get(i) == null) {
                bitmap[i / 8] |= (byte) (1 << (i % 8));
                nulls = true;
            } else {
                System.arraycopy(bytes(values.get(i)), 0, data, i * 16, 16);
            }
        }
        return ok(FixedColumn.uuids("u", data, nulls ? bitmap : null));
    }

    private static List<UUID> sample() {
        return Arrays.asList(MIDDLE, null, LOW, HIGH);
    }

    @Test
    void testType() {
        assertEquals(DataType.UUID, ok(DataType.parse("uuid")));
        assertEquals(UUID.class, DataType.UUID.type());
        assertEquals(16, DataType.UUID.size());
        assertEquals(DataType.UUID, DataType.of(MIDDLE));
    }

    @Test
    void testInvalid() {
        failsWith(FixedColumn.uuids("u", new byte[15], null), Kind.INVALID);
        failsWith(FixedColumn.uuids("u", new byte[32], new byte[2]), Kind.INVALID);
    }

    @Test
    void testColumn() {
        final var column = fixed(sample());
        assertEquals(DataType.UUID, column.type());
        assertEquals(16, column.width());
        assertEquals(sample(), column.values());
        assertInstanceOf(UUID.class, column.value(0));
        assertEquals(MIDDLE.getMostSignificantBits(), column.word(0, 0));
        assertEquals(MIDDLE.getLeastSignificantBits(), column.word(0, 8));
        final var boxed = ok(ListColumn.of("u", DataType.UUID, new ArrayList<Object>(sample()), true));
        assertEquals(boxed.slice(1, 3).values(), column.slice(1, 3).values());
        assertEquals(boxed.filter(new int[]{3, 0}).values(), column.filter(new int[]{3, 0}).values());
        final var joined = ok(Column.concat(List.of(column.slice(0, 2), column.slice(2))));
        assertInstanceOf(FixedColumn.class, joined);
        assertEquals(DataType.UUID, joined.type());
        assertEquals(sample(), joined.values());
        // A BINARY piece of the same width is another type.
        final var binary = ok(FixedColumn.of("u", 16, bytes(LOW), null));
        failsWith(Column.concat(List.of(column, binary)), Kind.INVALID);
    }

    @Test
    void testBoxed() {
        final var schema = new Schema(List.of(Field.of("u", DataType.UUID)));
        failsWith(Table.rows("t", List.of(Map.of("u", MIDDLE.toString())), schema), Kind.INVALID);
        assertEquals(MIDDLE, ok(Table.rows("t", List.of(Map.of("u", MIDDLE)), schema)).row(0).get("u"));
    }

    @Test
    void testOrder() {
        assertTrue(LOW.compareTo(HIGH) > 0, "UUID.compareTo is signed");
        assertTrue(Conversions.compare(LOW, HIGH) < 0);
        assertTrue(Conversions.compare(HIGH, MIDDLE) < 0);
        assertEquals(0, Conversions.compare(MIDDLE, UUID.fromString(MIDDLE.toString())));
        // The order of the text.
        final var sorted = new ArrayList<>(List.of(MIDDLE, HIGH, LOW));
        sorted.sort(Conversions::compare);
        assertEquals(List.of(LOW, HIGH, MIDDLE), sorted);
        assertEquals(sorted.stream().map(UUID::toString).sorted().toList(),
                sorted.stream().map(UUID::toString).toList());
    }

    @Test
    void testText() {
        assertEquals(MIDDLE, Conversions.uuid(MIDDLE.toString().toUpperCase()).orElseThrow());
        assertTrue(Conversions.uuid("1-1-1-1-1").isEmpty());
        assertTrue(Conversions.uuid(MIDDLE.toString().replace("-", "")).isEmpty());
        assertTrue(Conversions.uuid("not a uuid").isEmpty());
        assertEquals(MIDDLE, Conversions.uuid(bytes(MIDDLE)));
        assertEquals(List.of(MIDDLE.toString()), List.of(Conversions.uuid(bytes(MIDDLE)).toString()));
    }

    @Test
    void testBounds() {
        assertEquals(HIGH, ColumnBounds.decode(bytes(HIGH), DataType.UUID));
        assertNull(ColumnBounds.decode(new byte[15], DataType.UUID));
        assertEquals(MIDDLE, ColumnBounds.typed(MIDDLE.toString(), DataType.UUID));
        assertEquals(MIDDLE, ColumnBounds.typed(MIDDLE, DataType.UUID));
    }

    @Test
    void testFilter() {
        final var bounds = Map.of("u", new ColumnBounds(LOW, HIGH, 0L, null, 10, true));
        for (final var value : List.<Object>of(MIDDLE, MIDDLE.toString())) {
            // LOW < HIGH < MIDDLE unsigned: MIDDLE is above the bounds.
            assertFalse(RowFilter.compare("u", FilterOp.EQ, value).keep(bounds), value.toString());
            assertFalse(RowFilter.compare("u", FilterOp.GT, value).keep(bounds), value.toString());
            assertTrue(RowFilter.compare("u", FilterOp.LT, value).keep(bounds), value.toString());
            assertTrue(RowFilter.compare("u", FilterOp.EQ, value).matches(Map.of("u", MIDDLE)), value.toString());
            assertFalse(RowFilter.compare("u", FilterOp.GT, value).matches(Map.of("u", LOW)), value.toString());
            assertTrue(RowFilter.compare("u", FilterOp.LT, value).matches(Map.of("u", HIGH)), value.toString());
        }
        // A UUID literal against a UUID's text in a row.
        assertTrue(RowFilter.compare("u", FilterOp.EQ, MIDDLE).matches(Map.of("u", MIDDLE.toString())));
        // Text that is not a UUID compares with nothing: no match, no pruning.
        assertFalse(RowFilter.compare("u", FilterOp.EQ, "zzz").matches(Map.of("u", MIDDLE)));
        assertTrue(RowFilter.compare("u", FilterOp.EQ, "zzz").keep(bounds));
    }
}
