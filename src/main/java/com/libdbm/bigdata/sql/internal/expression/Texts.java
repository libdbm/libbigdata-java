package com.libdbm.bigdata.sql.internal.expression;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The string functions over whole string columns, on their UTF-8 bytes. Each gives the values its row kernel gives,
 * without boxing a value or building a string where the bytes suffice; a call with an argument that is not a string
 * column takes the row kernel.
 */
final class Texts {

    private Texts() {
    }

    /**
     * A kernel that takes {@code vector} when every argument is a string column of type STRING, else
     * {@code fallback}.
     *
     * @param vector   the kernel over string columns
     * @param fallback the row kernel
     * @return the kernel
     */
    static Builtin.Kernel vector(final Vector vector, final Builtin.Kernel fallback) {
        return (call, batch) -> {
            final var columns = new ArrayList<StringColumn>(call.arguments().size());
            for (final var argument : call.arguments()) {
                final var column = Malformed.unwrap(argument.column(batch));
                if (!(column instanceof StringColumn strings) || argument.type() != DataType.STRING) {
                    return fallback.evaluate(call, batch);
                }
                columns.add(strings);
            }
            return vector.apply(columns, batch.rows());
        };
    }

    /**
     * The null bitmap of {@code column} for {@code rows} rows, a copy, or null when it has no null.
     */
    private static byte[] nulls(final StringColumn column, final int rows) {
        // From the column's first row.
        final var bitmap = Internals.access().nulls(column);
        if (bitmap == null) {
            return null;
        }
        final var out = new byte[(rows + 7) >>> 3];
        System.arraycopy(bitmap, 0, out, 0, Math.min(out.length, bitmap.length));
        return out;
    }

    /**
     * LENGTH: each value's code points, counted as the bytes that do not continue one.
     *
     * @param columns the one argument
     * @param rows    the rows
     * @return an INT64 column
     */
    static Result<Column, ErrorDetails> lengths(final List<StringColumn> columns, final int rows) {
        final var column = columns.getFirst();
        final var access = Internals.access();
        final var bytes = (byte[]) access.buffer(column);
        final var offsets = access.offsets(column);
        final var out = new long[rows];
        for (var i = 0; i < rows; i++) {
            var count = 0L;
            for (var at = offsets[i]; at < offsets[i + 1]; at++) {
                if ((bytes[at] & 0xC0) != 0x80) {
                    count++;
                }
            }
            out[i] = count;
        }
        return Result.ok(access.integers("expr", DataType.INT64, out, nulls(column, rows)));
    }

    /**
     * {@code a || b}: the two values' bytes one after the other, NULL when either is.
     *
     * @param columns the two arguments
     * @param rows    the rows
     * @return a string column, or LIMIT past the largest array a batch holds
     */
    static Result<Column, ErrorDetails> joins(final List<StringColumn> columns, final int rows) {
        final var left = columns.getFirst();
        final var right = columns.get(1);
        final var access = Internals.access();
        final var a = (byte[]) access.buffer(left);
        final var b = (byte[]) access.buffer(right);
        final var x = access.offsets(left);
        final var y = access.offsets(right);
        final var first = nulls(left, rows);
        final var second = nulls(right, rows);
        byte[] bitmap = null;
        if (first != null || second != null) {
            bitmap = new byte[(rows + 7) >>> 3];
            for (var i = 0; i < bitmap.length; i++) {
                bitmap[i] = (byte) ((first == null ? 0 : first[i]) | (second == null ? 0 : second[i]));
            }
        }
        final var offsets = new int[rows + 1];
        var size = 0L;
        for (var i = 0; i < rows; i++) {
            if (bitmap == null || (bitmap[i >>> 3] & 1 << (i & 7)) == 0) {
                size += x[i + 1] - x[i] + y[i + 1] - y[i];
            }
            if (size > Limits.ARRAY) {
                return Result.fail(Kind.LIMIT, "A batch's joined strings exceed an array: " + size + " bytes");
            }
            offsets[i + 1] = (int) size;
        }
        final var out = new byte[(int) size];
        for (var i = 0; i < rows; i++) {
            if (offsets[i + 1] > offsets[i]) {
                final var head = x[i + 1] - x[i];
                System.arraycopy(a, x[i], out, offsets[i], head);
                System.arraycopy(b, y[i], out, offsets[i] + head, y[i + 1] - y[i]);
            }
        }
        return Result.ok(access.strings("expr", offsets, out, bitmap));
    }

    /**
     * UPPER or LOWER: an ASCII value mapped byte by byte, any other through {@code Character}'s case of each code
     * point, as the row kernel cases it.
     *
     * @param columns the one argument
     * @param rows    the rows
     * @param upper   whether to upper case
     * @return a string column
     */
    static Result<Column, ErrorDetails> cased(final List<StringColumn> columns, final int rows, final boolean upper) {
        final var column = columns.getFirst();
        final var access = Internals.access();
        final var bytes = (byte[]) access.buffer(column);
        final var offsets = access.offsets(column);
        final var bitmap = nulls(column, rows);
        // The column's own bytes: a view shares its parent's whole buffer.
        var out = new byte[offsets[rows] - offsets[0]];
        final var ends = new int[rows + 1];
        var size = 0;
        for (var i = 0; i < rows; i++) {
            final var from = offsets[i];
            final var to = offsets[i + 1];
            var ascii = true;
            for (var at = from; at < to && ascii; at++) {
                ascii = bytes[at] >= 0;
            }
            byte[] piece = null;
            if (!ascii) {
                final var text = new String(bytes, from, to - from, StandardCharsets.UTF_8);
                final var cased = new StringBuilder(text.length());
                text.codePoints().forEach(point -> cased.appendCodePoint(upper ? Character.toUpperCase(point)
                        : Character.toLowerCase(point)));
                piece = cased.toString().getBytes(StandardCharsets.UTF_8);
            }
            final var length = piece == null ? to - from : piece.length;
            if (size + length > out.length) {
                out = Arrays.copyOf(out, Math.max(size + length, out.length * 2));
            }
            if (piece != null) {
                System.arraycopy(piece, 0, out, size, length);
            } else {
                for (var at = from; at < to; at++) {
                    final var c = bytes[at];
                    out[size + at - from] = upper ? c >= 'a' && c <= 'z' ? (byte) (c - 32) : c
                            : c >= 'A' && c <= 'Z' ? (byte) (c + 32) : c;
                }
            }
            size += length;
            ends[i + 1] = size;
        }
        return Result.ok(access.strings("expr", ends, size == out.length ? out : Arrays.copyOf(out, size), bitmap));
    }

    /**
     * A function over the string columns of a call's arguments, for {@code rows} rows.
     */
    @FunctionalInterface
    interface Vector {
        Result<Column, ErrorDetails> apply(List<StringColumn> columns, int rows);
    }
}
