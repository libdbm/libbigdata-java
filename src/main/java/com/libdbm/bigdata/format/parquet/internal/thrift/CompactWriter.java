package com.libdbm.bigdata.format.parquet.internal.thrift;

import com.libdbm.bigdata.util.Varint;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.List;
import java.util.function.BiConsumer;

/**
 * A Thrift compact protocol writer into a growable buffer. The methods taking a field
 * id write a whole field, and write nothing for a null value, so an unset optional field is skipped.
 */
public final class CompactWriter {

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ArrayDeque<Integer> stack = new ArrayDeque<>();
    private int last;

    /**
     * The bytes written so far.
     *
     * @return a copy of the bytes
     */
    public byte[] bytes() {
        return out.toByteArray();
    }

    /**
     * Begin a struct: its field ids count from zero.
     */
    public void begin() {
        stack.push(last);
        last = 0;
    }

    /**
     * End a struct, restoring the enclosing struct's last field id.
     */
    public void end() {
        last = stack.pop();
    }

    /**
     * Write the header of field {@code id} of {@code type}; its value follows.
     *
     * @param type the field's {@link TType}, not {@link TType#BOOL}: a boolean field is written by
     *             {@link #bool(int, Boolean)}, its value being in its header
     * @param id   the field id
     * @throws IllegalArgumentException for a boolean or unknown type, a programming error
     */
    public void field(final int type, final int id) {
        if (type == TType.BOOL) {
            throw new IllegalArgumentException("A boolean field is written by bool(id, value)");
        }
        header(id, Compact.code(type));
    }

    /**
     * Write the stop that ends a struct's fields.
     */
    public void stop() {
        out.write(TType.STOP);
    }

    /**
     * Write a list header.
     *
     * @param type   the elements' {@link TType}
     * @param length the number of elements
     */
    public void list(final int type, final int length) {
        final var code = Compact.code(type);
        if (length <= 14) {
            out.write((length << 4) | code);
        } else {
            out.write(0xf0 | code);
            Varint.write(out, Integer.toUnsignedLong(length));
        }
    }

    /**
     * Write a boolean inside a container.
     *
     * @param value the value
     */
    public void bool(final boolean value) {
        out.write(value ? Compact.TRUE : Compact.FALSE);
    }

    /**
     * Write a byte.
     *
     * @param value the value; its low 8 bits are written
     */
    public void i8(final int value) {
        out.write(value & 0xff);
    }

    /**
     * Write a 16-bit integer.
     *
     * @param value the value
     */
    public void i16(final int value) {
        i32(value);
    }

    /**
     * Write a 32-bit integer. Its 64-bit zigzag code is its 32-bit zigzag code, as {@code value} fits 32 bits.
     *
     * @param value the value
     */
    public void i32(final int value) {
        i64(value);
    }

    /**
     * Write a 64-bit integer.
     *
     * @param value the value
     */
    public void i64(final long value) {
        Varint.write(out, Varint.zigzag(value));
    }

    /**
     * Write a 64-bit float, little-endian.
     *
     * @param value the value
     */
    public void f64(final double value) {
        final var bits = Double.doubleToRawLongBits(value);
        for (var i = 0; i < 8; i++) {
            out.write((int) (bits >>> (8 * i)));
        }
    }

    /**
     * Write a string as UTF-8.
     *
     * @param value the text
     */
    public void string(final String value) {
        binary(value.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Write binary bytes.
     *
     * @param value the bytes
     */
    public void binary(final byte[] value) {
        Varint.write(out, value.length);
        out.writeBytes(value);
    }

    /**
     * Write boolean field {@code id}, its value in the header.
     *
     * @param id    the field id
     * @param value the value, or null to write nothing
     */
    public void bool(final int id, final Boolean value) {
        if (value != null) {
            header(id, value ? Compact.TRUE : Compact.FALSE);
        }
    }

    /**
     * Write byte field {@code id}.
     *
     * @param id    the field id
     * @param value the value, or null to write nothing
     */
    public void i8(final int id, final Integer value) {
        if (value != null) {
            field(TType.BYTE, id);
            i8(value);
        }
    }

    /**
     * Write 16-bit field {@code id}.
     *
     * @param id    the field id
     * @param value the value, or null to write nothing
     */
    public void i16(final int id, final Integer value) {
        if (value != null) {
            field(TType.I16, id);
            i16(value);
        }
    }

    /**
     * Write 32-bit field {@code id}.
     *
     * @param id    the field id
     * @param value the value, or null to write nothing
     */
    public void i32(final int id, final Integer value) {
        if (value != null) {
            field(TType.I32, id);
            i32(value);
        }
    }

    /**
     * Write 64-bit field {@code id}.
     *
     * @param id    the field id
     * @param value the value, or null to write nothing
     */
    public void i64(final int id, final Long value) {
        if (value != null) {
            field(TType.I64, id);
            i64(value);
        }
    }

    /**
     * Write string field {@code id}.
     *
     * @param id    the field id
     * @param value the text, or null to write nothing
     */
    public void string(final int id, final String value) {
        if (value != null) {
            field(TType.STRING, id);
            string(value);
        }
    }

    /**
     * Write binary field {@code id}.
     *
     * @param id    the field id
     * @param value the bytes, or null to write nothing
     */
    public void binary(final int id, final byte[] value) {
        if (value != null) {
            field(TType.STRING, id);
            binary(value);
        }
    }

    /**
     * Write struct field {@code id}.
     *
     * @param id    the field id
     * @param value the struct, or null to write nothing
     */
    public void struct(final int id, final Struct value) {
        if (value != null) {
            field(TType.STRUCT, id);
            value.write(this);
        }
    }

    /**
     * Write struct field {@code id} holding a struct with no fields, such as a union's {@code DateType} member.
     *
     * @param id the field id
     */
    public void empty(final int id) {
        struct(id, writer -> {
        });
    }

    /**
     * Write list field {@code id}.
     *
     * @param <T>     the element type
     * @param id      the field id
     * @param type    the elements' {@link TType}
     * @param values  the elements, or null to write nothing
     * @param element writes one element
     */
    public <T> void list(final int id, final int type, final List<T> values,
                         final BiConsumer<CompactWriter, T> element) {
        if (values != null) {
            field(TType.LIST, id);
            list(type, values.size());
            for (final var value : values) {
                element.accept(this, value);
            }
        }
    }

    /**
     * Write list field {@code id} of structs.
     *
     * @param id     the field id
     * @param values the structs, or null to write nothing
     */
    public void structs(final int id, final List<? extends Struct> values) {
        list(id, TType.STRUCT, values, (writer, value) -> value.write(writer));
    }

    private void header(final int id, final int code) {
        final var delta = id - last;
        if (id > last && delta <= 15) {
            out.write((delta << 4) | code);
        } else {
            out.write(code);
            i16(id);
        }
        last = id;
    }
}
