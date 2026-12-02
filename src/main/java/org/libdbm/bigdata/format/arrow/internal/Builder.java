package org.libdbm.bigdata.format.arrow.internal;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Builds a FlatBuffer, just enough for Arrow's IPC metadata. A FlatBuffer is built back to front: children are written
 * first and referenced by forward unsigned offsets. Every object is identified by its tail, its distance from the end
 * of the buffer, which growth does not change. Tables carry a signed offset to a vtable mapping each field to its
 * offset within the table (0 for an absent field), and an identical vtable is written once and shared. Scalars are
 * little-endian, and each is aligned to its size.
 */
public final class Builder {

    // The tails of the vtables written, for reuse.
    private final List<Integer> vtables = new ArrayList<>();
    private ByteBuffer buffer;
    // The bytes written, measured from the end of the buffer.
    private int tail = 0;
    private int alignment = 1;
    private boolean finished = false;
    // The table being built: each field's tail, or 0 when absent, and the tail where it started.
    private int[] fields;
    private int start = 0;

    /**
     * A builder with an initial 1,024 bytes.
     */
    public Builder() {
        this(1_024);
    }

    /**
     * A builder with {@code size} bytes to start, doubled as it fills.
     *
     * @param size the initial capacity, at least 1
     */
    public Builder(final int size) {
        buffer = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * The finished buffer: the offset of the {@code root} table first, then everything written, padded to the
     * largest alignment used. Nothing can be written after it.
     *
     * @param root the root table's tail
     * @return the bytes
     */
    public byte[] finish(final int root) {
        final var before = size();
        prepare(Math.max(4, alignment), 1, 0);
        final var length = size();
        putInt(length, length - root);
        for (var i = before + 1; i <= length - 4; i++) {
            buffer.put(at(i), (byte) 0);
        }
        finished = true;
        final var capacity = buffer.capacity();
        return Arrays.copyOfRange(buffer.array(), capacity - length, capacity);
    }

    // The bytes written, padded to the alignment.
    private int size() {
        return tail + (-tail & (alignment - 1));
    }

    /**
     * Starts a table of {@code count} fields.
     *
     * @param count the number of fields its schema declares
     */
    public void start(final int count) {
        fields = new int[count];
        start = tail;
    }

    /**
     * Adds a boolean field, unless it is the default.
     *
     * @param field    the field's index
     * @param value    the value
     * @param fallback the schema's default
     */
    public void bool(final int field, final boolean value, final boolean fallback) {
        if (value == fallback) {
            return;
        }
        prepare(1, 1, 0);
        track(field);
        buffer.put(at(tail), (byte) (value ? 1 : 0));
    }

    /**
     * Adds an unsigned byte field, such as an enum or a union's type, unless it is the default.
     *
     * @param field    the field's index
     * @param value    the value, 0 to 255
     * @param fallback the schema's default
     */
    public void u8(final int field, final int value, final int fallback) {
        if (value == fallback) {
            return;
        }
        prepare(1, 1, 0);
        track(field);
        buffer.put(at(tail), (byte) value);
    }

    /**
     * Adds a signed 16-bit field, unless it is the default.
     *
     * @param field    the field's index
     * @param value    the value
     * @param fallback the schema's default
     */
    public void i16(final int field, final int value, final int fallback) {
        if (value == fallback) {
            return;
        }
        prepare(2, 1, 0);
        track(field);
        buffer.putShort(at(tail), (short) value);
    }

    /**
     * Adds a signed 32-bit field, unless it is the default.
     *
     * @param field    the field's index
     * @param value    the value
     * @param fallback the schema's default
     */
    public void i32(final int field, final int value, final int fallback) {
        if (value == fallback) {
            return;
        }
        prepare(4, 1, 0);
        track(field);
        putInt(tail, value);
    }

    /**
     * Adds a signed 64-bit field, unless it is the default.
     *
     * @param field    the field's index
     * @param value    the value
     * @param fallback the schema's default
     */
    public void i64(final int field, final long value, final long fallback) {
        if (value == fallback) {
            return;
        }
        prepare(8, 1, 0);
        track(field);
        buffer.putLong(at(tail), value);
    }

    /**
     * Adds a field referencing a table, vector or string already written, such as a union's value. An
     * {@code offset} of 0, which no object has, adds nothing.
     *
     * @param field  the field's index
     * @param offset the object's tail, or 0 for none
     */
    public void offset(final int field, final int offset) {
        if (offset == 0) {
            return;
        }
        prepare(4, 1, 0);
        track(field);
        putInt(tail, tail - offset);
    }

    private void track(final int field) {
        fields[field] = tail;
    }

    /**
     * Ends the table started by {@link #start}: writes its vtable, or reuses an identical one written earlier.
     *
     * @return the table's tail
     */
    public int end() {
        // Space for the signed offset to the vtable.
        prepare(4, 1, 0);
        final var table = tail;
        final var length = table - start;
        final var count = fields.length;
        final var offsets = new int[count];
        for (var i = 0; i < count; i++) {
            offsets[i] = fields[i] == 0 ? 0 : table - fields[i];
        }
        // The vtable's size, the table's size, then each field's offset.
        final var slots = 2 + count;
        final var bytes = slots * 2;
        var vtable = 0;
        for (final var candidate : vtables) {
            if (same(candidate, bytes, offsets)) {
                vtable = candidate;
                break;
            }
        }
        if (vtable == 0) {
            prepare(2, slots, 0);
            vtable = tail;
            final var position = at(tail);
            buffer.putShort(position, (short) bytes);
            buffer.putShort(position + 2, (short) length);
            for (var i = 0; i < count; i++) {
                buffer.putShort(position + 4 + 2 * i, (short) offsets[i]);
            }
            vtables.add(vtable);
        }
        putInt(table, vtable - table);
        fields = null;
        return table;
    }

    // Whether the vtable at candidate has bytes bytes and these field offsets. The table size is not
    // compared.
    private boolean same(final int candidate, final int bytes, final int[] offsets) {
        final var position = at(candidate);
        if (Short.toUnsignedInt(buffer.getShort(position)) != bytes) {
            return false;
        }
        for (var i = 0; i < offsets.length; i++) {
            if (Short.toUnsignedInt(buffer.getShort(position + 4 + 2 * i)) != offsets[i]) {
                return false;
            }
        }
        return true;
    }

    /**
     * Writes a string: its UTF-8 length, its bytes and a terminating 0.
     *
     * @param value the string
     * @return the string's tail
     */
    public int string(final String value) {
        final var bytes = value.getBytes(StandardCharsets.UTF_8);
        prepare(4, 1, bytes.length + 1);
        putInt(tail, bytes.length);
        final var position = at(tail) + 4;
        buffer.put(position, bytes);
        buffer.put(position + bytes.length, (byte) 0);
        return tail;
    }

    /**
     * Writes a vector of offsets to objects already written, such as tables.
     *
     * @param offsets the objects' tails, in element order
     * @return the vector's tail
     */
    public int offsets(final int[] offsets) {
        prepare(4, 1 + offsets.length, 0);
        final var result = tail;
        var element = tail;
        putInt(element, offsets.length);
        element -= 4;
        for (final var offset : offsets) {
            putInt(element, element - offset);
            element -= 4;
        }
        return result;
    }

    /**
     * Writes a vector of inline structs, each a multiple of {@code align} bytes.
     *
     * @param structs the structs' bytes, in element order
     * @param align   the structs' alignment
     * @return the vector's tail
     */
    public int structs(final List<byte[]> structs, final int align) {
        for (var i = structs.size() - 1; i >= 0; i--) {
            final var bytes = structs.get(i);
            prepare(align, bytes.length / align, 0);
            buffer.put(at(tail), bytes);
        }
        prepare(4, 1, 0);
        putInt(tail, structs.size());
        return tail;
    }

    // Makes room for count values of size bytes and extra bytes more, after zero padding that aligns the end of
    // them to size.
    private void prepare(final int size, final int count, final int extra) {
        if (finished) {
            throw new IllegalStateException("the FlatBuffer is finished");
        }
        if (alignment < size) {
            alignment = size;
        }
        final var bytes = size * count + extra;
        final var padding = -(tail + bytes) & (size - 1);
        ensure(padding + bytes);
        for (var i = tail + 1; i <= tail + padding; i++) {
            buffer.put(at(i), (byte) 0);
        }
        tail += padding + bytes;
    }

    // Grows the buffer by doubling until extra more bytes fit, keeping what is written at its end.
    private void ensure(final int extra) {
        final var capacity = buffer.capacity();
        if (tail + extra <= capacity) {
            return;
        }
        var size = capacity * 2;
        while (tail + extra > size) {
            size *= 2;
        }
        final var grown = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        grown.put(size - tail, buffer, capacity - tail, tail);
        buffer = grown;
    }

    // The index in the buffer of a tail.
    private int at(final int position) {
        return buffer.capacity() - position;
    }

    private void putInt(final int position, final int value) {
        buffer.putInt(at(position), value);
    }
}
