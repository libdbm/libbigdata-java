package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Internals;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link FixedColumn}: the same values a {@link ListColumn} of the same bytes gives, read without allocating, and
 * slices that share their parent's buffer. The column holds five 4-byte values, the third null.
 */
class FixedColumnTests {

    private static final byte[] DATA = {
            0, 0, 0, 1,
            0, 0, 0, 2,
            9, 9, 9, 9,
            (byte) 0x80, 0, 0, 0,
            (byte) 0xFF, 1, 2, 3};

    /**
     * The null bitmap of the third row.
     */
    private static byte[] bitmap() {
        final var bits = Bitmap.allocate(5);
        Bitmap.set(bits, 2);
        return bits;
    }

    private static FixedColumn fixed() {
        return ok(FixedColumn.of("k", 4, DATA, bitmap()));
    }

    /**
     * The boxed column of the same values.
     */
    private static ListColumn listed() {
        final var values = new ArrayList<Object>();
        for (var i = 0; i < 5; i++) {
            values.add(i == 2 ? null : Arrays.copyOfRange(DATA, i * 4, i * 4 + 4));
        }
        return ok(ListColumn.of("k", DataType.BINARY, values, true));
    }

    /**
     * {@code column}'s values with each array as a list, so they compare by content.
     */
    private static List<Object> contents(final Column column) {
        return column.values().stream().map(value -> value == null ? null : (Object) toList((byte[]) value)).toList();
    }

    private static List<Byte> toList(final byte[] bytes) {
        final var out = new ArrayList<Byte>(bytes.length);
        for (final var b : bytes) {
            out.add(b);
        }
        return out;
    }

    @Test
    void testOfInvalid() {
        failsWith(FixedColumn.of("k", 0, new byte[0], null), Kind.INVALID);
        failsWith(FixedColumn.of("k", 4, new byte[5], null), Kind.INVALID);
        failsWith(FixedColumn.of("k", 4, new byte[8], new byte[2]), Kind.INVALID);
    }

    @Test
    void testOfCopies() {
        final var data = DATA.clone();
        final var column = ok(FixedColumn.of("k", 4, data, null));
        data[3] = 7;
        assertArrayEquals(new byte[]{0, 0, 0, 1}, (byte[]) column.value(0));
    }

    @Test
    void testValues() {
        final var column = fixed();
        assertEquals(DataType.BINARY, column.type());
        assertEquals(5, column.size());
        assertEquals(4, column.width());
        assertTrue(column.nullable());
        assertTrue(column.nulls());
        assertTrue(column.isNull(2));
        assertNull(column.value(2));
        assertEquals(contents(listed()), contents(column));
        assertEquals(5 * 4 + Bitmap.bytes(5), column.memory());
    }

    @Test
    void testSliceFilterCopy() {
        final var column = fixed();
        final var list = listed();
        assertEquals(contents(list.slice(1, 4)), contents(column.slice(1, 4)));
        assertEquals(contents(list.slice(3)), contents(column.slice(3)));
        final var rows = new int[]{4, 2, 0};
        assertEquals(contents(list.filter(rows)), contents(column.filter(rows)));
        assertEquals(contents(list), contents(column.copy()));
        assertEquals("j", column.withName("j").name());
        assertEquals(contents(list), contents(column.withName("j")));
        assertSame(Internals.access().buffer(column), Internals.access().buffer(column.slice(1, 4)));
        assertThrows(IndexOutOfBoundsException.class, () -> column.filter(new int[]{5}));
    }

    @Test
    void testConcat() {
        final var column = fixed();
        final var joined = ok(Column.concat(List.of(column.slice(0, 2), column.slice(2))));
        assertInstanceOf(FixedColumn.class, joined);
        assertEquals(contents(column), contents(joined));
        final var mixed = ok(Column.concat(List.of(column.slice(0, 2), listed().slice(2))));
        assertInstanceOf(ListColumn.class, mixed);
        assertEquals(contents(column), contents(mixed));
        final var other = ok(FixedColumn.of("k", 2, new byte[]{1, 2}, null));
        assertInstanceOf(ListColumn.class, ok(Column.concat(List.of(column, other))));
    }

    @Test
    void testReads() {
        final var column = fixed().slice(1);
        for (var i = 0; i < column.size(); i++) {
            final var value = (byte[]) column.value(i);
            if (value == null) {
                final var zeros = new byte[]{5, 5, 5, 5};
                column.read(i, zeros, 0);
                assertArrayEquals(new byte[4], zeros);
                assertTrue(column.compare(i, new byte[]{0}) < 0);
                continue;
            }
            final var out = new byte[6];
            column.read(i, out, 2);
            assertArrayEquals(value, Arrays.copyOfRange(out, 2, 6));
            assertEquals(0, column.compare(i, value));
            assertEquals(Integer.signum(Arrays.compareUnsigned(value, new byte[]{(byte) 0x80, 0, 0, 0})),
                    Integer.signum(column.compare(i, new byte[]{(byte) 0x80, 0, 0, 0})));
        }
        assertThrows(IndexOutOfBoundsException.class, () -> fixed().word(0, 0));
    }

    @Test
    void testWord() {
        final var bytes = new byte[16];
        for (var i = 0; i < 16; i++) {
            bytes[i] = (byte) (i + 1);
        }
        final var column = ok(FixedColumn.of("u", 16, bytes, null));
        assertEquals(0x0102030405060708L, column.word(0, 0));
        assertEquals(0x090A0B0C0D0E0F10L, column.word(0, 8));
        assertFalse(column.nulls());
        assertThrows(IndexOutOfBoundsException.class, () -> column.word(0, 9));
    }

    @Test
    void testAConcatPastAnArrayIsInvalid() {
        // One piece of 1,024 rows 4,096 bytes wide, listed 600 times: 2.5 GB, refused before anything is copied.
        final var piece = ok(FixedColumn.of("k", 4096, new byte[1024 * 4096], null));
        failsWith(Column.concat(Collections.nCopies(600, (Column) piece)), Kind.INVALID,
                "would hold 614400 rows of 2516582400 fixed-width bytes");
        // Rows alone: 2,200 references to a column of 2^20 rows.
        final var rows = ok(IntegerColumn.of("k", DataType.INT64, Collections.nCopies(1 << 20, 1L)));
        failsWith(Column.concat(Collections.nCopies(2200, (Column) rows)), Kind.INVALID,
                "would hold 2306867200 rows");
    }
}
