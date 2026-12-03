package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.StringColumn;

import java.util.List;
import java.util.Optional;

/**
 * Library-internal operations on columns that bypass copying: building a column over a buffer the caller hands
 * over, and reading a column's raw buffers. Format readers and SQL kernels use these on hot paths. The package is not
 * exported, so callers outside the library cannot reach them and columns stay immutable to them.
 */
public interface Access {

    /**
     * An integer column over {@code data} ({@code byte[]} for int8 up to {@code long[]} for int64) and an optional
     * null bitmap, without copying. Throws {@link IllegalArgumentException} for a buffer that does not match
     * {@code type} or a bitmap of the wrong length.
     */
    IntegerColumn integers(String name, DataType type, Object data, byte[] bitmap);

    /**
     * As {@link #integers}, for a float column over a {@code float[]} or {@code double[]}.
     */
    FloatColumn floats(String name, DataType type, Object data, byte[] bitmap);

    /**
     * A string column over UTF-8 {@code bytes} and {@code offsets} (one more than there are rows, starting at 0,
     * never decreasing, ending within the bytes) and an optional null bitmap, without copying. Throws
     * {@link IllegalArgumentException} for offsets or a bitmap that do not fit.
     */
    StringColumn strings(String name, int[] offsets, byte[] bytes, byte[] bitmap);

    /**
     * A boolean column of {@code size} values over value {@code bits} (a set bit means true) and an optional null
     * bitmap, without copying. Throws {@link IllegalArgumentException} for bitmaps that do not hold {@code size}
     * values.
     */
    BoolColumn booleans(String name, int size, byte[] bits, byte[] bitmap);

    /**
     * A date, timestamp, time or decimal column over {@code data} (days since 1970-01-01, microseconds since the
     * epoch, microseconds since midnight, or unscaled values of at most 18 digits) and an optional null bitmap,
     * without copying. Its values are those a {@code ListColumn} of the type
     * gives. Throws {@link IllegalArgumentException} for another type or a bitmap of the wrong length.
     */
    Column primitives(String name, DataType type, long[] data, byte[] bitmap);

    /**
     * A column of {@code type}, BINARY or UUID, of values {@code width} bytes each, end to end in {@code data}, and an
     * optional null bitmap, without copying. Throws {@link IllegalArgumentException} for another type, a UUID width
     * other than 16, a width below 1, a {@code data} length that is not a multiple of it, or a bitmap of the wrong
     * length.
     */
    FixedColumn fixed(String name, DataType type, int width, byte[] data, byte[] bitmap);

    /**
     * A {@link #primitives} column of {@code type} from boxed {@code values}, or empty when {@code type} is not a date,
     * timestamp, time or decimal or a value has no integer that gives it back (a date that is not a UTC midnight, an
     * instant or a duration finer than a microsecond, an unscaled value past 64 bits, a null in a column that is not
     * {@code nullable}). The caller checks a decimal's precision.
     */
    Optional<Column> encode(String name, DataType type, List<?> values, boolean nullable);

    /**
     * Whether {@code column} is a date, timestamp, time or decimal column held as one {@code long} a value.
     */
    boolean primitive(Column column);

    /**
     * The backing buffer of a column: the primitive array of a numeric column, the UTF-8 bytes of a string column,
     * the value bits of a boolean column, the {@code long[]} of a {@link #primitive} column, the values end to end of a
     * {@link FixedColumn}, the unmodifiable value list of a boxed column. The caller must not change it.
     */
    Object buffer(Column column);

    /**
     * The index of {@code column}'s first row in its {@link #buffer} and {@link #bitmap}: a slice is a view of its
     * parent's buffers, so a raw reader indexes row {@code i} at {@code start + i}, and a bitmap's bit
     * likewise. 0 for a column that is not a view.
     *
     * @param column the column
     * @return its first row's index
     */
    int start(Column column);

    /**
     * {@code column}'s values as a buffer of exactly its rows from index 0: its own buffer when it holds just them,
     * else a copy of its range. For a reader that hands the buffer on to code indexing it from 0;
     * a reader that loops over the buffer itself reads {@link #buffer} from {@link #start}.
     *
     * @param column an integer, float, primitive, fixed-width or boolean column (a boolean's packed bits realigned to
     *               bit 0; a fixed-width column's rows, width bytes each)
     * @return its values, as {@link #buffer} types them
     */
    Object range(Column column);

    /**
     * {@code column}'s null bitmap from its first row, for a reader that hands it on as {@link #range} hands the
     * values: its own bitmap when it starts at 0, else a copy of its range; null when no row is NULL.
     *
     * @param column the column
     * @return the bitmap, a set bit a NULL row, or null
     */
    byte[] nulls(Column column);

    /**
     * {@code column}'s null bitmap from its first row whenever it has one, as {@link #nulls} gives it, so a writer
     * that records nullability by the bitmap's presence keeps it: null only for a column with no bitmap.
     *
     * @param column the column
     * @return the bitmap, a set bit a NULL row, or null
     */
    byte[] aligned(Column column);

    /**
     * The offsets of exactly {@code column}'s rows into its {@link #buffer}, the caller must not change them: row
     * {@code i}'s bytes run from {@code offsets[i]} to {@code offsets[i + 1]}. A view's offsets are a copy of its
     * range, 4 bytes a row, still pointing into its parent's shared bytes, so the first need not be 0.
     *
     * @param column the column
     * @return its {@code size() + 1} offsets
     */
    int[] offsets(StringColumn column);

    /**
     * A dictionary encoding of a string column, made from its bytes without decoding a string.
     */
    Codes codes(StringColumn column);

    /**
     * The null bitmap of a column (a set bit means null), or null when it has none; the caller must not change it.
     */
    byte[] bitmap(Column column);
}
