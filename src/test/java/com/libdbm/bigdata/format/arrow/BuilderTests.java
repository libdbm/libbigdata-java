package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.format.arrow.internal.Builder;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Builder}: every field kind read back through {@link Flat}, defaults omitted, shared vtables, alignment and
 * growth, and the same bytes as a reference FlatBuffers builder.
 */
class BuilderTests {

    // The bytes a reference FlatBuffers builder, of initial size 16, writes for the calls of build().
    private static final String REFERENCE = "20000000000000000000160024002300220020001c0010000c0008000400000016"
            + "00000020000000400000006000000000000000000100000000000090eefefffeff030102000000fbffffffffffffff"
            + "060000000000000000000000000000000000000000000000020000001800000004000000f6ffffff0900000000000600"
            + "0800040006000000070000000600000068c3a96c6c6f0000";

    private static byte[] pair(final long first, final long second) {
        return ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN).putLong(first).putLong(second).array();
    }

    // A root table of every field kind: bool, u8, i16, i32, i64, a string, a vector of two tables, a vector of two
    // 16-byte structs, and an i32 at its default.
    private static byte[] build(final Builder builder) {
        final var name = builder.string("héllo");
        builder.start(1);
        builder.i32(0, 7, 0);
        final var first = builder.end();
        builder.start(1);
        builder.i32(0, 9, 0);
        final var second = builder.end();
        final var tables = builder.offsets(new int[]{first, second});
        final var structs = builder.structs(List.of(pair(-5, 6), new byte[16]), 8);
        builder.start(9);
        builder.bool(0, true, false);
        builder.u8(1, 3, 0);
        builder.i16(2, -2, 0);
        builder.i32(3, -70_000, 0);
        builder.i64(4, 1L << 40, 0);
        builder.offset(5, name);
        builder.offset(6, tables);
        builder.offset(7, structs);
        builder.i32(8, 0, 0);
        return builder.finish(builder.end());
    }

    @Test
    void testEveryFieldKindReadsBack() {
        final var flat = new Flat(build(new Builder()));
        final var root = flat.root();
        assertTrue(flat.bool(root, 0, false));
        assertEquals(3, flat.u8(root, 1, 0));
        assertEquals(-2, flat.i16(root, 2, 0));
        assertEquals(-70_000, flat.i32(root, 3, 0));
        assertEquals(1L << 40, flat.i64(root, 4, 0));
        assertEquals("héllo", flat.string(root, 5));
        assertEquals(2, flat.length(root, 6));
        assertEquals(7, flat.i32(flat.element(root, 6, 0), 0, 0));
        assertEquals(9, flat.i32(flat.element(root, 6, 1), 0, 0));
        assertEquals(2, flat.length(root, 7));
        assertEquals(-5, flat.i64(flat.struct(root, 7, 0, 16)));
        assertEquals(6, flat.i64(flat.struct(root, 7, 0, 16) + 8));
        assertEquals(0, flat.i64(flat.struct(root, 7, 1, 16)));
    }

    @Test
    void testTheBytes() {
        assertEquals(REFERENCE, HexFormat.of().formatHex(build(new Builder(16))));
    }

    @Test
    void testAFieldAtItsDefaultIsOmitted() {
        final var builder = new Builder();
        builder.start(6);
        builder.bool(0, false, false);
        builder.u8(1, 2, 2);
        builder.i16(2, 5, 5);
        builder.i32(3, -1, -1);
        builder.i64(4, 0, 0);
        builder.offset(5, 0);
        final var flat = new Flat(builder.finish(builder.end()));
        final var root = flat.root();
        for (var field = 0; field < 6; field++) {
            assertEquals(0, flat.locate(root, field));
        }
        assertEquals(-1, flat.i32(root, 3, -1));
        // A value other than the default is written, though it is zero.
        final var other = new Builder();
        other.start(1);
        other.i32(0, 0, -1);
        final var written = new Flat(other.finish(other.end()));
        assertNotEquals(0, written.locate(written.root(), 0));
        assertEquals(0, written.i32(written.root(), 0, -1));
    }

    @Test
    void testIdenticalVtablesAreShared() {
        final var builder = new Builder();
        final var tables = new ArrayList<Integer>();
        for (var i = 0; i < 3; i++) {
            builder.start(2);
            builder.i32(0, i + 1, 0);
            builder.i32(1, i + 10, 0);
            tables.add(builder.end());
        }
        builder.start(2);
        builder.i32(1, 4, 0);
        tables.add(builder.end());
        final var vector = builder.offsets(tables.stream().mapToInt(Integer::intValue).toArray());
        builder.start(1);
        builder.offset(0, vector);
        final var flat = new Flat(builder.finish(builder.end()));
        final var root = flat.root();
        final var vtables = new ArrayList<Long>();
        for (var i = 0; i < 4; i++) {
            final var table = flat.element(root, 0, i);
            vtables.add(table - flat.i32(table));
            if (i < 3) {
                assertEquals(i + 1, flat.i32(table, 0, 0));
                assertEquals(i + 10, flat.i32(table, 1, 0));
            }
        }
        assertEquals(vtables.getFirst(), vtables.get(1));
        assertEquals(vtables.getFirst(), vtables.get(2));
        assertNotEquals(vtables.getFirst(), vtables.get(3));
        assertEquals(4, flat.i32(flat.element(root, 0, 3), 1, 0));
        assertEquals(0, flat.i32(flat.element(root, 0, 3), 0, 0));
    }

    @Test
    void testEightByteScalarsAndStructsAreAligned() {
        final var builder = new Builder();
        final var name = builder.string("abc");
        final var structs = builder.structs(List.of(pair(1, 2), pair(3, 4), pair(5, 6)), 8);
        builder.start(4);
        builder.u8(0, 1, 0);
        builder.i64(1, -1, 0);
        builder.offset(2, name);
        builder.offset(3, structs);
        final var bytes = builder.finish(builder.end());
        assertEquals(0, bytes.length % 8);
        final var flat = new Flat(bytes);
        final var root = flat.root();
        assertEquals(0, flat.locate(root, 1) % 8);
        assertEquals(-1, flat.i64(root, 1, 0));
        for (var i = 0; i < 3; i++) {
            final var element = flat.struct(root, 3, i, 16);
            assertEquals(0, element % 8);
            assertEquals(2 * i + 1, flat.i64(element));
            assertEquals(2 * i + 2, flat.i64(element + 8));
        }
        assertEquals(0, flat.root() % 4);
    }

    @Test
    void testTheBufferGrowsPastItsInitialSize() {
        final var builder = new Builder();
        final var text = "x".repeat(3_000);
        final var name = builder.string(text);
        final var tables = new int[300];
        for (var i = 0; i < tables.length; i++) {
            builder.start(1);
            builder.i64(0, i, -1);
            tables[i] = builder.end();
        }
        final var vector = builder.offsets(tables);
        builder.start(2);
        builder.offset(0, name);
        builder.offset(1, vector);
        final var bytes = builder.finish(builder.end());
        assertTrue(bytes.length > 1_024);
        final var flat = new Flat(bytes);
        final var root = flat.root();
        assertEquals(text, flat.string(root, 0));
        assertEquals(300, flat.length(root, 1));
        for (var i = 0; i < tables.length; i++) {
            assertEquals(i, flat.i64(flat.element(root, 1, i), 0, -1));
        }
    }
}
