package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Flat} over a FlatBuffer laid out by hand: each accessor, and every read of a corrupt message is a CORRUPT
 * {@link Malformed} rather than an index exception.
 */
class FlatTests {

    // The root table, at 32, and its vtable, at 4.
    private static final int TABLE = 32;

    private ByteBuffer bytes;

    private static void corrupt(final Executable read, final String message) {
        final var error = assertThrows(Malformed.class, read);
        assertEquals(Kind.CORRUPT, error.details().kind());
        assertEquals(message, error.details().message());
    }

    @BeforeEach
    void setup() {
        bytes = ByteBuffer.allocate(136).order(ByteOrder.LITTLE_ENDIAN);
        bytes.putInt(0, TABLE);
        // The vtable: its size, the table's size, and nine field slots; field 8 is absent and field 9 is past it.
        bytes.putShort(4, (short) 22);
        bytes.putShort(6, (short) 32);
        final short[] slots = {4, 8, 16, 6, 7, 12, 24, 28, 0};
        for (var i = 0; i < slots.length; i++) {
            bytes.putShort(8 + 2 * i, slots[i]);
        }
        // The bytes after the vtable are not a slot, though they would read as one for field 9.
        bytes.putShort(26, (short) 4);
        bytes.putInt(TABLE, TABLE - 4);
        bytes.putShort(36, (short) -2);
        bytes.put(38, (byte) 1);
        bytes.put(39, (byte) 3);
        bytes.putInt(40, -70_000);
        bytes.putInt(44, 64 - 44);
        bytes.putLong(48, 1L << 40);
        bytes.putInt(56, 72 - 56);
        bytes.putInt(60, 92 - 60);
        // The string "abc" and its terminator.
        bytes.putInt(64, 3);
        bytes.put(68, (byte) 'a').put(69, (byte) 'b').put(70, (byte) 'c').put(71, (byte) 0);
        // A vector of two offsets to tables, at 120 and 128.
        bytes.putInt(72, 2);
        bytes.putInt(76, 120 - 76);
        bytes.putInt(80, 128 - 80);
        // A vector of two 8-byte structs.
        bytes.putInt(92, 2);
        bytes.putLong(96, -5);
        bytes.putLong(104, 6);
        // The two tables share one vtable, at 112, of one int field.
        bytes.putShort(112, (short) 6);
        bytes.putShort(114, (short) 8);
        bytes.putShort(116, (short) 4);
        bytes.putInt(120, 120 - 112);
        bytes.putInt(124, 7);
        bytes.putInt(128, 128 - 112);
        bytes.putInt(132, 9);
    }

    private Flat flat() {
        return new Flat(bytes.array());
    }

    @Test
    void testTheRootIsTheFirstOffset() {
        assertEquals(TABLE, flat().root());
    }

    @Test
    void testRawReadsAreLittleEndian() {
        final var flat = flat();
        assertEquals(3, flat.u8(39));
        assertEquals(-2, flat.i16(36));
        assertEquals(65_534, flat.u16(36));
        assertEquals(-70_000, flat.i32(40));
        assertEquals(4_294_897_296L, flat.u32(40));
        assertEquals(1L << 40, flat.i64(48));
        assertEquals(64, flat.deref(44));
    }

    @Test
    void testScalarFieldsAndTheirDefaults() {
        final var flat = flat();
        assertEquals(-2, flat.i16(TABLE, 0, 5));
        assertEquals(-70_000, flat.i32(TABLE, 1, 5));
        assertEquals(1L << 40, flat.i64(TABLE, 2, 5));
        assertTrue(flat.bool(TABLE, 3, false));
        assertEquals(3, flat.u8(TABLE, 4, 0));
        // Field 8 is absent and field 9 lies past the vtable: both take the default.
        assertEquals(5, flat.i16(TABLE, 8, 5));
        assertEquals(5, flat.i32(TABLE, 9, 5));
        assertEquals(5L, flat.i64(TABLE, 9, 5));
        assertTrue(flat.bool(TABLE, 9, true));
        assertFalse(flat.bool(TABLE, 8, false));
        assertEquals(4, flat.u8(TABLE, 9, 4));
        assertEquals(0, flat.locate(TABLE, 8));
        assertEquals(0, flat.locate(TABLE, 9));
        assertEquals(TABLE + 4, flat.locate(TABLE, 0));
    }

    @Test
    void testOffsetAndStringFields() {
        final var flat = flat();
        assertEquals(64, flat.offset(TABLE, 5));
        assertEquals(0, flat.offset(TABLE, 8));
        assertEquals("abc", flat.string(TABLE, 5));
        assertNull(flat.string(TABLE, 8));
    }

    @Test
    void testAUnionIsATypeAndAnOffset() {
        // A union is a u8 type field beside an offset field; here type 3 and the vector's tables.
        final var flat = flat();
        assertEquals(3, flat.u8(TABLE, 4, 0));
        final var first = flat.element(TABLE, 6, 0);
        assertEquals(7, flat.i32(first, 0, 0));
    }

    @Test
    void testOffsetVectors() {
        final var flat = flat();
        assertEquals(2, flat.length(TABLE, 6));
        assertEquals(0, flat.length(TABLE, 8));
        final var first = flat.element(TABLE, 6, 0);
        final var second = flat.element(TABLE, 6, 1);
        assertEquals(120, first);
        assertEquals(128, second);
        assertEquals(7, flat.i32(first, 0, 0));
        assertEquals(9, flat.i32(second, 0, 0));
    }

    @Test
    void testStructVectors() {
        final var flat = flat();
        assertEquals(2, flat.length(TABLE, 7));
        assertEquals(-5, flat.i64(flat.struct(TABLE, 7, 0, 8)));
        assertEquals(6, flat.i64(flat.struct(TABLE, 7, 1, 8)));
    }

    @Test
    void testAViewReadsOnlyItsBytes() {
        final var padded = new byte[140];
        System.arraycopy(bytes.array(), 0, padded, 4, 136);
        final var flat = new Flat(padded, 4, 136);
        assertEquals("abc", flat.string(TABLE, 5));
        corrupt(() -> flat.u8(136), "FlatBuffer read of 1 bytes at 136 runs past the 136-byte message");
    }

    @Test
    void testAReadPastTheMessageIsCorrupt() {
        final var flat = flat();
        corrupt(() -> flat.i64(130), "FlatBuffer read of 8 bytes at 130 runs past the 136-byte message");
        corrupt(() -> flat.u8(-1), "FlatBuffer read of 1 bytes at -1 runs past the 136-byte message");
    }

    @Test
    void testATableOffsetOutsideTheMessageIsCorrupt() {
        bytes.putInt(0, 5_000);
        final var flat = flat();
        assertEquals(5_000, flat.root());
        corrupt(() -> flat.i32(flat.root(), 0, 0), "FlatBuffer read of 4 bytes at 5000 runs past the 136-byte message");
    }

    @Test
    void testAnOffsetOfFourGigabytesIsCorrupt() {
        bytes.putInt(0, -1);
        final var flat = flat();
        corrupt(() -> flat.i32(flat.root(), 0, 0),
                "FlatBuffer read of 4 bytes at 4294967295 runs past the 136-byte message");
    }

    @Test
    void testAVtableOutsideTheMessageIsCorrupt() {
        bytes.putInt(TABLE, -500);
        corrupt(() -> flat().i16(TABLE, 0, 0), "FlatBuffer read of 2 bytes at 532 runs past the 136-byte message");
    }

    @Test
    void testANegativeVtableOffsetIsCorrupt() {
        bytes.putInt(TABLE, 1_000);
        corrupt(() -> flat().i16(TABLE, 0, 0), "FlatBuffer read of 2 bytes at -968 runs past the 136-byte message");
    }

    @Test
    void testAFieldPastTheMessageIsCorrupt() {
        bytes.putShort(8 + 2 * 2, (short) 200);
        corrupt(() -> flat().i64(TABLE, 2, 0), "FlatBuffer read of 8 bytes at 232 runs past the 136-byte message");
    }

    @Test
    void testAVectorLengthPastTheMessageIsCorrupt() {
        bytes.putInt(72, 61);
        corrupt(() -> flat().length(TABLE, 6), "FlatBuffer vector runs past the message");
        bytes.putInt(72, -1);
        corrupt(() -> flat().length(TABLE, 6), "FlatBuffer vector runs past the message");
        // Sixty elements of one byte each would still fit.
        bytes.putInt(72, 60);
        assertEquals(60, flat().length(TABLE, 6));
    }

    @Test
    void testAnElementPastTheMessageIsCorrupt() {
        bytes.putInt(80, 1_000);
        corrupt(() -> flat().i32(flat().element(TABLE, 6, 1), 0, 0),
                "FlatBuffer read of 4 bytes at 1080 runs past the 136-byte message");
    }

    @Test
    void testAStringPastTheMessageIsCorrupt() {
        bytes.putInt(64, 69);
        corrupt(() -> flat().string(TABLE, 5), "FlatBuffer string runs past the message");
        bytes.putInt(64, -1);
        corrupt(() -> flat().string(TABLE, 5), "FlatBuffer string runs past the message");
    }

    @Test
    void testAStringWithoutItsTerminatorReads() {
        // The reader checks a string's length against the message, not its terminator: a message that ends
        // where the terminator would be still reads the string.
        final var flat = new Flat(bytes.array(), 0, 71);
        assertEquals("abc", flat.string(TABLE, 5));
        bytes.put(71, (byte) 'x');
        assertEquals("abc", flat().string(TABLE, 5));
    }

    @Test
    void testInvalidUTF8InAStringIsCorrupt() {
        bytes.put(69, (byte) 0xFF);
        corrupt(() -> flat().string(TABLE, 5), "Invalid UTF-8 in a FlatBuffer string");
    }
}
