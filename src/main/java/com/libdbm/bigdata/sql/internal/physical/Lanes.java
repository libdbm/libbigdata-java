package com.libdbm.bigdata.sql.internal.physical;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Internals;

import java.util.ArrayList;
import java.util.List;

/**
 * How the key tables read a batch's key parts as 64-bit lanes: each part's field (its type, and a decimal's precision
 * and scale) and each text part's {@link Texts}. An integer column reads as its values widened, a date, timestamp, time
 * or decimal column of the part's own type as its integers (a date's days never meet a timestamp's microseconds), a
 * text column as each text's number, a float as its bits with NaN one value and -0.0 as 0.0; a boxed column is retyped
 * through {@link Columns#of} and read again; a column with no such form has no lanes. Also the engine's one mixer
 * ({@link #mix}) and the per-row hash over parts ({@link #hash}) every key table uses.
 */
final class Lanes {

    /**
     * What a NULL key part adds to a row's hash.
     */
    static final long NULL = 0x5bd1e995L;
    private static final Access ACCESS = Internals.access();
    /**
     * The multiplier a row's hash takes before each part is added.
     */
    private static final long STEP = 0x9E3779B97F4A7C15L;

    private final List<Field> fields;
    private final Texts[] texts;

    /**
     * The lanes of key parts of {@code fields}.
     *
     * @param fields each part's field: its type, and a decimal's precision and scale
     */
    Lanes(final List<Field> fields) {
        this.fields = List.copyOf(fields);
        this.texts = new Texts[fields.size()];
        for (var k = 0; k < texts.length; k++) {
            if (fields.get(k).type() == DataType.STRING) {
                texts[k] = new Texts();
            }
        }
    }

    /**
     * Row {@code i}'s hash over {@code views}, as {@link #hash} gives it with no part skipped.
     *
     * @param views the parts
     * @param i     the row
     * @return the hash
     */
    static long row(final List<View> views, final int i) {
        var h = 0L;
        for (final var view : views) {
            h = h * STEP + (view.empty(i) ? NULL : view.values()[i]);
        }
        return mix(h);
    }

    /**
     * MurmurHash3's 64-bit finalizer: every bit of {@code value} moves every bit of the result, so keys that differ
     * only in high bits still spread over the low bits a table indexes by.
     *
     * @param value the value
     * @return its mixed hash
     */
    static long mix(final long value) {
        var x = value ^ (value >>> 33);
        x *= 0xff51afd7ed558ccdL;
        x ^= x >>> 33;
        x *= 0xc4ceb9fe1a85ec53L;
        return x ^ (x >>> 33);
    }

    /**
     * Each of the {@code n} rows' hash over {@code views}, a NULL part as {@link #NULL}, then {@link #mix}ed.
     * When {@code absent} is given, a row with a NULL in a part {@code skips} marks, or a text with no
     * number (-2), is marked 1 in it.
     *
     * @param views  the parts
     * @param n      the rows
     * @param skips  each part whose NULL gives a row no match, or null for none
     * @param absent the rows with no match, set here; or null when no row can have none
     * @return the hashes
     */
    static long[] hash(final List<View> views, final int n, final boolean[] skips, final byte[] absent) {
        final var hashes = new long[n];
        for (var k = 0; k < views.size(); k++) {
            final var view = views.get(k);
            final var values = view.values();
            final var nulls = view.nulls();
            final var text = view.offsets() != null;
            if (nulls == null && !text) {
                for (var i = 0; i < n; i++) {
                    hashes[i] = hashes[i] * STEP + values[i];
                }
                continue;
            }
            final var skipped = skips != null && skips[k];
            for (var i = 0; i < n; i++) {
                final long part;
                if (nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0) {
                    if (skipped) {
                        absent[i] = 1;
                    }
                    part = NULL;
                } else {
                    part = values[i];
                    if (text && part == -2 && absent != null) {
                        absent[i] = 1;
                    }
                }
                hashes[i] = hashes[i] * STEP + part;
            }
        }
        for (var i = 0; i < n; i++) {
            hashes[i] = mix(hashes[i]);
        }
        return hashes;
    }

    /**
     * An integer buffer's values as longs: the buffer itself when it already is one. The aggregates' typed states
     * read their integer arguments through it too.
     *
     * @param buffer an integer column's buffer
     * @return its values as longs
     */
    static long[] widened(final Object buffer) {
        return switch (buffer) {
            case long[] longs -> longs;
            case int[] ints -> {
                final var out = new long[ints.length];
                for (var i = 0; i < ints.length; i++) {
                    out[i] = ints[i];
                }
                yield out;
            }
            case short[] shorts -> {
                final var out = new long[shorts.length];
                for (var i = 0; i < shorts.length; i++) {
                    out[i] = shorts[i];
                }
                yield out;
            }
            case byte[] bytes -> {
                final var out = new long[bytes.length];
                for (var i = 0; i < bytes.length; i++) {
                    out[i] = bytes[i];
                }
                yield out;
            }
            default -> throw new IllegalStateException("Not an integer buffer: " + buffer.getClass());
        };
    }

    /**
     * A float buffer's values as their bits, NaN and -0.0 made canonical.
     */
    private static long[] bits(final Object buffer) {
        return switch (buffer) {
            case double[] doubles -> {
                final var out = new long[doubles.length];
                for (var i = 0; i < doubles.length; i++) {
                    out[i] = bits(doubles[i]);
                }
                yield out;
            }
            case float[] floats -> {
                final var out = new long[floats.length];
                for (var i = 0; i < floats.length; i++) {
                    out[i] = bits(floats[i]);
                }
                yield out;
            }
            default -> throw new IllegalStateException("Not a float buffer: " + buffer.getClass());
        };
    }

    /**
     * {@code value}'s bits, every NaN one value and -0.0 as 0.0.
     */
    private static long bits(final double value) {
        return value == 0 ? 0L : Double.doubleToLongBits(value);
    }

    /**
     * Part {@code k}'s text dictionary, or null when the part is not text.
     *
     * @param k the part
     * @return the dictionary, or null
     */
    Texts texts(final int k) {
        return texts[k];
    }

    /**
     * Every part of {@code keys} as {@link #view} reads it, or null when one has no lane form.
     *
     * @param keys a column per part
     * @param add  whether a text not yet numbered is given a number, else it reads as -2
     * @return the views, or null
     */
    List<View> views(final List<Column> keys, final boolean add) {
        final var out = new ArrayList<View>(fields.size());
        for (var k = 0; k < fields.size(); k++) {
            final var read = view(keys.get(k), k, add);
            if (read == null) {
                return null;
            }
            out.add(read);
        }
        return out;
    }

    /**
     * Key part {@code k} of a batch, {@code column}, as its lane reads it, or the same after {@link Columns#of}
     * types a boxed column; null when it has no such form.
     *
     * @param column the part's column
     * @param k      the part
     * @param add    whether a text not yet numbered is given a number, else it reads as -2
     * @return the view, or null
     */
    View view(final Column column, final int k, final boolean add) {
        final var read = read(column, k, add);
        if (read != null) {
            return read;
        }
        final var field = fields.get(k);
        final var type = field.type().integer() ? DataType.INT64 : field.type();
        final var typed = Columns.of(Field.of(column.name(), type, true).withDecimal(field.precision(),
                field.scale()), column.values());
        return typed instanceof Ok<Column, ErrorDetails>(var retyped) ? read(retyped, k, add) : null;
    }

    /**
     * {@link #view} of {@code column} as it stands, or null.
     */
    private View read(final Column column, final int k, final boolean add) {
        final var type = fields.get(k).type();
        // The lanes are indexed from 0: a slice's values and bitmap from its first row.
        final var nulls = ACCESS.nulls(column);
        return switch (column) {
            case IntegerColumn integers when type.integer() -> new View(widened(ACCESS.range(integers)), nulls, null);
            case StringColumn text when texts[k] != null -> texts[k].number(text, add);
            // A double by its bits, NaN as one value and -0.0 as 0.0, as Key compares them.
            case FloatColumn floats when type.floating() -> new View(bits(ACCESS.range(floats)), nulls, null);
            case Column primitive when ACCESS.primitive(primitive) && primitive.type() == type -> new View(
                    (long[]) ACCESS.range(primitive), nulls, null);
            default -> null;
        };
    }

    /**
     * A batch's key part as a lane reads it.
     *
     * @param values  each row's lane (a text row's number, -1 for NULL)
     * @param nulls   the null bitmap (a set bit is NULL), or null when no row is NULL
     * @param offsets for a text part, the column's offsets, to weigh a new group by its bytes; else null
     */
    record View(long[] values, byte[] nulls, int[] offsets) {

        /**
         * Row {@code i}'s bytes, 0 for a part that is not text.
         *
         * @param i the row
         * @return the bytes
         */
        int length(final int i) {
            return offsets == null ? 0 : offsets[i + 1] - offsets[i];
        }

        /**
         * Whether row {@code i} is NULL.
         *
         * @param i the row
         * @return whether it is NULL
         */
        boolean empty(final int i) {
            return nulls != null && (nulls[i >> 3] & (1 << (i & 7))) != 0;
        }
    }
}
