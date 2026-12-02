package org.libdbm.bigdata.format.arrow.internal;

import org.libdbm.bigdata.core.internal.Malformed;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * Reads a FlatBuffer. Positions are byte offsets from the start of the message, whose first four bytes hold the root
 * table's offset. Every offset comes from the untrusted message, so every read is checked against the message's bounds,
 * and a read outside it throws a CORRUPT {@link Malformed} rather than an index exception; there is no separate
 * verifier pass. Positions are {@code long}, so an offset of up to 4 GiB never overflows before it is checked.
 */
public final class Flat {

    private final ByteBuffer data;
    private final int size;

    /**
     * A reader of the FlatBuffer that is the whole of {@code bytes}.
     *
     * @param bytes the message
     */
    public Flat(final byte[] bytes) {
        this(bytes, 0, bytes.length);
    }

    /**
     * A reader of the FlatBuffer held in {@code length} bytes of {@code bytes} from {@code offset}: a view of a
     * message within a larger buffer. Position 0 is {@code offset}.
     *
     * @param bytes  the buffer holding the message
     * @param offset where the message starts
     * @param length the message's length in bytes
     */
    public Flat(final byte[] bytes, final int offset, final int length) {
        this.data = ByteBuffer.wrap(bytes, offset, length).slice().order(ByteOrder.LITTLE_ENDIAN);
        this.size = length;
    }

    /**
     * The position of the root table.
     *
     * @return the position the offset at 0 references
     */
    public long root() {
        return deref(0);
    }

    /**
     * The unsigned byte at {@code position}.
     *
     * @param position the byte's position
     * @return the value, 0 to 255
     */
    public int u8(final long position) {
        return Byte.toUnsignedInt(data.get(check(position, 1)));
    }

    /**
     * The signed 16-bit integer at {@code position}.
     *
     * @param position the integer's position
     * @return the value
     */
    public int i16(final long position) {
        return data.getShort(check(position, 2));
    }

    /**
     * The unsigned 16-bit integer at {@code position}.
     *
     * @param position the integer's position
     * @return the value, 0 to 65,535
     */
    public int u16(final long position) {
        return Short.toUnsignedInt(data.getShort(check(position, 2)));
    }

    /**
     * The signed 32-bit integer at {@code position}.
     *
     * @param position the integer's position
     * @return the value
     */
    public int i32(final long position) {
        return data.getInt(check(position, 4));
    }

    /**
     * The unsigned 32-bit integer at {@code position}.
     *
     * @param position the integer's position
     * @return the value, 0 to 2^32 - 1
     */
    public long u32(final long position) {
        return Integer.toUnsignedLong(data.getInt(check(position, 4)));
    }

    /**
     * The signed 64-bit integer at {@code position}.
     *
     * @param position the integer's position
     * @return the value
     */
    public long i64(final long position) {
        return data.getLong(check(position, 8));
    }

    // A read of size bytes at position, checked against the message.
    private int check(final long position, final int count) {
        if (position < 0 || position + count > size) {
            throw Malformed.corrupt("FlatBuffer read of " + count + " bytes at " + position + " runs past the " + size
                    + "-byte message");
        }
        return (int) position;
    }

    /**
     * The position of the object the unsigned offset at {@code position} references.
     *
     * @param position the offset's position
     * @return the referenced position
     */
    public long deref(final long position) {
        return position + u32(position);
    }

    /**
     * The position of field {@code field} of the table at {@code table}, or 0 when the field is absent: its vtable
     * slot is 0 or lies past the vtable.
     *
     * @param table the table's position
     * @param field the field's index
     * @return the field's position, or 0
     */
    public long locate(final long table, final int field) {
        final long vtable = table - i32(table);
        final var length = u16(vtable);
        final var slot = 4 + 2 * field;
        if (slot >= length) {
            return 0;
        }
        final var offset = u16(vtable + slot);
        return offset == 0 ? 0 : table + offset;
    }

    /**
     * A signed 16-bit field.
     *
     * @param table    the table's position
     * @param field    the field's index
     * @param fallback the value of an absent field
     * @return the value
     */
    public int i16(final long table, final int field, final int fallback) {
        final var location = locate(table, field);
        return location == 0 ? fallback : i16(location);
    }

    /**
     * A signed 32-bit field.
     *
     * @param table    the table's position
     * @param field    the field's index
     * @param fallback the value of an absent field
     * @return the value
     */
    public int i32(final long table, final int field, final int fallback) {
        final var location = locate(table, field);
        return location == 0 ? fallback : i32(location);
    }

    /**
     * A signed 64-bit field.
     *
     * @param table    the table's position
     * @param field    the field's index
     * @param fallback the value of an absent field
     * @return the value
     */
    public long i64(final long table, final int field, final long fallback) {
        final var location = locate(table, field);
        return location == 0 ? fallback : i64(location);
    }

    /**
     * A boolean field: any byte but 0 is true.
     *
     * @param table    the table's position
     * @param field    the field's index
     * @param fallback the value of an absent field
     * @return the value
     */
    public boolean bool(final long table, final int field, final boolean fallback) {
        final var location = locate(table, field);
        return location == 0 ? fallback : u8(location) != 0;
    }

    /**
     * An unsigned byte field, such as an enum or a union's type.
     *
     * @param table    the table's position
     * @param field    the field's index
     * @param fallback the value of an absent field
     * @return the value
     */
    public int u8(final long table, final int field, final int fallback) {
        final var location = locate(table, field);
        return location == 0 ? fallback : u8(location);
    }

    /**
     * The position of the table, vector or string an offset field references, such as a union's value.
     *
     * @param table the table's position
     * @param field the field's index
     * @return the referenced position, or 0 when the field is absent
     */
    public long offset(final long table, final int field) {
        final var location = locate(table, field);
        return location == 0 ? 0 : deref(location);
    }

    /**
     * A string field, decoded as UTF-8.
     *
     * @param table the table's position
     * @param field the field's index
     * @return the string, or null when the field is absent
     */
    public String string(final long table, final int field) {
        final var location = locate(table, field);
        if (location == 0) {
            return null;
        }
        final var start = deref(location);
        final var length = u32(start);
        if (start + 4 + length > size) {
            throw Malformed.corrupt("FlatBuffer string runs past the message");
        }
        try {
            return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(data.slice((int) start + 4, (int) length)).toString();
        } catch (final CharacterCodingException error) {
            throw Malformed.corrupt("Invalid UTF-8 in a FlatBuffer string");
        }
    }

    /**
     * The number of elements in the vector a field references. Each element takes at least a byte, so a length that
     * runs past the message is CORRUPT here rather than at its first element past the end.
     *
     * @param table the table's position
     * @param field the field's index
     * @return the number of elements, or 0 when the field is absent
     */
    public int length(final long table, final int field) {
        final var vector = offset(table, field);
        if (vector == 0) {
            return 0;
        }
        final var length = u32(vector);
        if (vector + 4 + length > size) {
            throw Malformed.corrupt("FlatBuffer vector runs past the message");
        }
        return (int) length;
    }

    /**
     * The position of the object element {@code index} of a vector of offsets references, such as a table.
     *
     * @param table the table's position
     * @param field the vector field's index
     * @param index the element's index
     * @return the referenced position
     */
    public long element(final long table, final int field, final int index) {
        final var vector = offset(table, field);
        return deref(vector + 4 + 4L * index);
    }

    /**
     * The position of element {@code index} of a vector of inline structs.
     *
     * @param table the table's position
     * @param field the vector field's index
     * @param index the element's index
     * @param width each struct's size in bytes
     * @return the element's position
     */
    public long struct(final long table, final int field, final int index, final int width) {
        final var vector = offset(table, field);
        return vector + 4 + (long) width * index;
    }
}
