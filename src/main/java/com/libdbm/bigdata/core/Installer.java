package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Codes;

import java.lang.reflect.Array;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * The core implementation of {@link Access}, installed by {@link IntegerColumn} when it loads.
 */
final class Installer implements Access {

    @Override
    public IntegerColumn integers(final String name, final DataType type, final Object data, final byte[] bitmap) {
        return IntegerColumn.adopt(name, type, data, bitmap);
    }

    @Override
    public FloatColumn floats(final String name, final DataType type, final Object data, final byte[] bitmap) {
        return FloatColumn.adopt(name, type, data, bitmap);
    }

    @Override
    public StringColumn strings(final String name, final int[] offsets, final byte[] bytes, final byte[] bitmap) {
        return StringColumn.adopt(name, offsets, bytes, bitmap);
    }

    @Override
    public BoolColumn booleans(final String name, final int size, final byte[] bits, final byte[] bitmap) {
        return BoolColumn.adopt(name, size, bits, bitmap);
    }

    @Override
    public Column primitives(final String name, final DataType type, final long[] data, final byte[] bitmap) {
        return PrimitiveColumn.adopt(name, type, data, bitmap);
    }

    @Override
    public FixedColumn fixed(final String name, final DataType type, final int width, final byte[] data,
                             final byte[] bitmap) {
        return FixedColumn.adopt(name, type, width, data, bitmap);
    }

    @Override
    public Optional<Column> encode(final String name, final DataType type, final List<?> values,
                                   final boolean nullable) {
        return Optional.ofNullable(PrimitiveColumn.encode(name, type, values, nullable));
    }

    @Override
    public boolean primitive(final Column column) {
        return column instanceof PrimitiveColumn;
    }

    @Override
    public Object buffer(final Column column) {
        return switch (column) {
            case IntegerColumn integers -> integers.data();
            case FloatColumn floats -> floats.data();
            case StringColumn strings -> strings.bytes();
            case BoolColumn booleans -> booleans.bits();
            case PrimitiveColumn primitives -> primitives.data();
            case FixedColumn fixed -> fixed.data();
            case ListColumn list -> list.data();
        };
    }

    @Override
    public byte[] bitmap(final Column column) {
        return switch (column) {
            case IntegerColumn integers -> integers.bitmap();
            case FloatColumn floats -> floats.bitmap();
            case StringColumn strings -> strings.bitmap();
            case BoolColumn booleans -> booleans.bitmap();
            case PrimitiveColumn primitives -> primitives.bitmap();
            case FixedColumn fixed -> fixed.bitmap();
            case ListColumn ignored -> null;
        };
    }

    @Override
    public int start(final Column column) {
        return switch (column) {
            case IntegerColumn integers -> integers.start();
            case FloatColumn floats -> floats.start();
            case PrimitiveColumn primitives -> primitives.start();
            case StringColumn strings -> strings.start();
            case BoolColumn booleans -> booleans.start();
            case FixedColumn fixed -> fixed.start();
            case ListColumn ignored -> 0;
        };
    }

    @Override
    public Object range(final Column column) {
        final var buffer = buffer(column);
        final var start = start(column);
        final var size = column.size();
        if (column instanceof BoolColumn) {
            // Packed bits: realigned to bit 0, an eighth of a byte a row.
            final var bits = (byte[]) buffer;
            return start == 0 && bits.length == Bitmap.bytes(size) ? bits : Bitmap.slice(bits, start, size);
        }
        if (column instanceof FixedColumn fixed) {
            // Values end to end: the view's rows, width bytes each.
            final var bytes = (byte[]) buffer;
            final var width = fixed.width();
            return start == 0 && bytes.length == size * width ? bytes
                    : Arrays.copyOfRange(bytes, start * width, (start + size) * width);
        }
        if (start == 0 && Array.getLength(buffer) == size) {
            return buffer;
        }
        final var out = Array.newInstance(buffer.getClass().getComponentType(), size);
        System.arraycopy(buffer, start, out, 0, size);
        return out;
    }

    @Override
    public byte[] nulls(final Column column) {
        return column.nulls() ? aligned(column) : null;
    }

    @Override
    public byte[] aligned(final Column column) {
        final var bitmap = bitmap(column);
        final var start = start(column);
        return bitmap == null || start == 0 ? bitmap : Bitmap.slice(bitmap, start, column.size());
    }

    @Override
    public int[] offsets(final StringColumn column) {
        // Exactly the view's offsets, pointing into the shared bytes: a copy of its range, 4 bytes a row, when it
        // is not its parent's whole.
        final var offsets = column.offsets();
        final var start = column.start();
        final var size = column.size();
        return start == 0 && offsets.length == size + 1 ? offsets
                : Arrays.copyOfRange(offsets, start, start + size + 1);
    }

    @Override
    public Codes codes(final StringColumn column) {
        return column.encode();
    }
}
