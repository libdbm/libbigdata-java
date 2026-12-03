package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Codes;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Strings stored as one UTF-8 buffer with an offset per row: row {@code i} is
 * {@code bytes[offsets[i], offsets[i + 1])}. A value costs its encoded bytes plus a four-byte offset. Nulls are a
 * packed bitmap (a set bit means null) present only when the column is nullable; a null row has an empty range.
 *
 * <p>UTF-8 cannot hold an unpaired UTF-16 surrogate, so a string holding one is refused.
 */
public final class StringColumn implements Column {

    /**
     * Offsets are 32-bit, so the buffer is capped at the largest {@code int}.
     */
    private static final long MAX = 0x7fffffffL;

    private final String name;
    private final int[] offsets;
    private final byte[] bytes;
    private final byte[] bitmap;
    private final boolean nullable;
    // The first row's index in offsets and bitmap, and the rows: a slice is a view of its parent's offsets, bytes and
    // bitmap, row i's bytes from offsets[start + i] to offsets[start + i + 1].
    private final int start;
    private final int size;
    private final boolean nulls;

    private StringColumn(final String name, final int[] offsets, final byte[] bytes, final byte[] bitmap,
            final boolean nullable) {
        this(name, offsets, bytes, bitmap, nullable, 0, offsets.length - 1);
    }

    private StringColumn(final String name, final int[] offsets, final byte[] bytes, final byte[] bitmap,
            final boolean nullable, final int start, final int size) {
        this.name = name;
        this.offsets = offsets;
        this.bytes = bytes;
        this.bitmap = bitmap;
        this.nullable = nullable;
        this.start = start;
        this.size = size;
        this.nulls = bitmap != null && Bitmap.any(bitmap, start, size);
    }

    /**
     * As {@link #of(String, List, boolean)}, nullable.
     *
     * @param name   the column's name, matching its schema field
     * @param values the strings, null for a null row
     * @return the nullable column, or an Err of kind INVALID for more than 2^31 - 1 bytes of UTF-8 or a string
     * holding an unpaired UTF-16 surrogate
     */
    public static Result<StringColumn, ErrorDetails> of(final String name, final List<String> values) {
        return of(name, values, true);
    }

    /**
     * A column encoding {@code values}, which may hold nulls when {@code nullable}. {@link Kind#INVALID} for a null
     * in a non-nullable column, more than 2^31 - 1 bytes of strings, or a string holding an unpaired UTF-16
     * surrogate, which UTF-8 cannot represent (a message naming the column and the row).
     *
     * @param name     the column's name, matching its schema field
     * @param values   the strings to encode, null for a null row
     * @param nullable whether the column may hold nulls
     * @return the column, or an Err of kind INVALID for a null when {@code nullable} is false, more than 2^31 - 1
     * bytes of UTF-8, or an unpaired surrogate
     */
    public static Result<StringColumn, ErrorDetails> of(final String name, final List<String> values,
            final boolean nullable) {
        final var count = values.size();
        final var offsets = new int[count + 1];
        final var bitmap = nullable ? Bitmap.allocate(count) : null;
        var buffer = new byte[Math.max(16, count * 8)];
        var size = 0;
        for (var i = 0; i < count; i++) {
            final var value = values.get(i);
            if (value != null) {
                // Each UTF-16 unit takes at most 3 bytes; a pair takes 4 for its 2 units.
                final var needed = (long) size + 3L * value.length();
                if (needed > MAX) {
                    return Result.fail(Kind.INVALID, "Column \"" + name + "\" holds more than " + MAX
                            + " bytes of strings");
                }
                if (needed > buffer.length) {
                    buffer = Arrays.copyOf(buffer, (int) Math.min(MAX, Math.max(needed, 2L * buffer.length)));
                }
                size = encode(value, buffer, size);
                if (size < 0) {
                    return Result.fail(Kind.INVALID, unpaired(name, i));
                }
            } else if (bitmap != null) {
                Bitmap.set(bitmap, i);
            } else {
                return Result.fail(Kind.INVALID,
                        "Column \"" + name + "\" is non-nullable but the value at index " + i + " is null");
            }
            offsets[i + 1] = size;
        }
        return Result.ok(new StringColumn(name, offsets, Arrays.copyOf(buffer, size), bitmap, nullable));
    }

    /**
     * The message for the value at {@code index} of the column {@code name} holding an unpaired UTF-16 surrogate.
     *
     * @param name  the column's name
     * @param index the row
     * @return the message
     */
    static String unpaired(final String name, final int index) {
        return "Column \"" + name + "\" value at index " + index + " holds an unpaired UTF-16 surrogate, which UTF-8 "
                + "cannot represent";
    }

    /**
     * Write {@code value} as UTF-8 into {@code out} at {@code at}; the new end, or -1 for an unpaired surrogate.
     */
    private static int encode(final String value, final byte[] out, final int at) {
        var position = at;
        for (var k = 0; k < value.length();) {
            final var point = value.codePointAt(k);
            k += Character.charCount(point);
            if (point >= 0xd800 && point <= 0xdfff) {
                return -1;
            }
            if (point < 0x80) {
                out[position++] = (byte) point;
            } else if (point < 0x800) {
                out[position++] = (byte) (0xc0 | (point >> 6));
                out[position++] = (byte) (0x80 | (point & 0x3f));
            } else if (point < 0x10000) {
                out[position++] = (byte) (0xe0 | (point >> 12));
                out[position++] = (byte) (0x80 | ((point >> 6) & 0x3f));
                out[position++] = (byte) (0x80 | (point & 0x3f));
            } else {
                out[position++] = (byte) (0xf0 | (point >> 18));
                out[position++] = (byte) (0x80 | ((point >> 12) & 0x3f));
                out[position++] = (byte) (0x80 | ((point >> 6) & 0x3f));
                out[position++] = (byte) (0x80 | (point & 0x3f));
            }
        }
        return position;
    }

    /**
     * A column over existing buffers without copying: {@code offsets} holds one more entry than there are rows,
     * starts at 0, never decreases and ends within {@code bytes}; a {@code bitmap}, when given, makes the column
     * nullable. Throws {@link IllegalArgumentException} otherwise.
     */
    static StringColumn adopt(final String name, final int[] offsets, final byte[] bytes, final byte[] bitmap) {
        if (offsets.length == 0 || offsets[0] != 0) {
            throw new IllegalArgumentException("Offsets must start at 0");
        }
        for (var i = 1; i < offsets.length; i++) {
            if (offsets[i] < offsets[i - 1]) {
                throw new IllegalArgumentException("Offsets decrease at " + i);
            }
        }
        if (offsets[offsets.length - 1] > bytes.length) {
            throw new IllegalArgumentException("Offsets end at " + offsets[offsets.length - 1] + " past "
                    + bytes.length + " bytes");
        }
        final var count = offsets.length - 1;
        if (bitmap != null && bitmap.length != Bitmap.bytes(count)) {
            throw new IllegalArgumentException("Null bitmap length " + bitmap.length + " != expected "
                    + Bitmap.bytes(count) + " for " + count + " rows");
        }
        return new StringColumn(name, offsets, bytes, bitmap, bitmap != null);
    }

    /**
     * UTF-8 byte order, which is code point order: the order of the statistics and of DuckDB, where
     * {@link String#compareTo} orders UTF-16 units and puts a character past U+FFFF below U+E000 to U+FFFF.
     */
    private static int order(final byte[] a, final int aStart, final int aEnd, final byte[] b, final int bStart,
            final int bEnd) {
        return Arrays.compareUnsigned(a, aStart, aEnd, b, bStart, bEnd);
    }

    /**
     * {@code pieces} joined into one column named {@code name}, buffers copied end to end, or {@link Kind#INVALID}
     * past 2^31 - 1 bytes of strings.
     */
    static Result<Column, ErrorDetails> concat(final String name, final List<StringColumn> pieces) {
        var rows = 0;
        var size = 0L;
        for (final var piece : pieces) {
            rows += piece.size();
            size += piece.offsets[piece.start + piece.size()] - piece.offsets[piece.start];
        }
        if (size > MAX) {
            return Result.fail(Kind.INVALID, "Column \"" + name + "\" holds more than " + MAX + " bytes of strings");
        }
        final var flag = pieces.stream().anyMatch(StringColumn::nullable);
        final var targets = new int[rows + 1];
        final var out = new byte[(int) size];
        final var bits = flag ? Bitmap.allocate(rows) : null;
        var row = 0;
        var at = 0;
        for (final var piece : pieces) {
            final var count = piece.size();
            final var base = piece.offsets[piece.start];
            final var used = piece.offsets[piece.start + count] - base;
            System.arraycopy(piece.bytes, base, out, at, used);
            for (var i = 0; i < count; i++) {
                targets[row + i + 1] = at + piece.offsets[piece.start + i + 1] - base;
            }
            if (bits != null && piece.bitmap != null) {
                Bitmap.copy(piece.bitmap, piece.start, bits, row, count);
            }
            row += count;
            at += used;
        }
        return Result.ok(new StringColumn(name, targets, out, bits, flag));
    }

    private boolean absent(final int index) {
        return bitmap != null && Bitmap.get(bitmap, start + index);
    }

    private String decode(final int index) {
        final var from = offsets[start + index];
        return new String(bytes, from, offsets[start + index + 1] - from, StandardCharsets.UTF_8);
    }

    /**
     * The value at {@code index}, or null for a null.
     *
     * @param index the row, from 0 to {@code size() - 1}
     * @return the decoded string, or null for a null row
     */
    public String toString(final int index) {
        Objects.checkIndex(index, size());
        return absent(index) ? null : decode(index);
    }

    /**
     * The order of the non-null row {@code index} against the non-null row {@code at} of {@code other}, read from
     * the bytes, in code point order.
     *
     * @param index a non-null row of this column, from 0 to {@code size() - 1}
     * @param other the column holding the row to compare against
     * @param at    a non-null row of {@code other}, from 0 to {@code other.size() - 1}
     * @return a negative number, zero or a positive number as this row is less than, equal to or greater than that row
     */
    public int compare(final int index, final StringColumn other, final int at) {
        Objects.checkIndex(index, size());
        Objects.checkIndex(at, other.size());
        return order(bytes, offsets[start + index], offsets[start + index + 1], other.bytes,
                other.offsets[other.start + at], other.offsets[other.start + at + 1]);
    }

    /**
     * The order of the non-null row {@code index} against the UTF-8 {@code value} of a string.
     *
     * @param index a non-null row of this column, from 0 to {@code size() - 1}
     * @param value the string to compare against, encoded as UTF-8
     * @return a negative number, zero or a positive number as the row is less than, equal to or greater than {@code
     * value}
     */
    public int compare(final int index, final byte[] value) {
        Objects.checkIndex(index, size());
        return order(bytes, offsets[start + index], offsets[start + index + 1], value, 0, value.length);
    }

    /**
     * A code per row, the same for rows holding equal values (all nulls share one), numbered by first appearance,
     * with the first row of each code. Hashes and compares the bytes, so no {@link String} is made.
     */
    Codes encode() {
        final var count = size();
        final var codes = new int[count];
        var firsts = new int[16];
        var hashes = new int[16];
        var slots = new int[64];
        Arrays.fill(slots, -1);
        var distinct = 0;
        var none = -1;
        for (var i = 0; i < count; i++) {
            if (absent(i)) {
                if (none < 0) {
                    none = distinct;
                    if (distinct == firsts.length) {
                        firsts = Arrays.copyOf(firsts, firsts.length * 2);
                        hashes = Arrays.copyOf(hashes, hashes.length * 2);
                    }
                    firsts[distinct++] = i;
                }
                codes[i] = none;
                continue;
            }
            final var from = offsets[start + i];
            final var end = offsets[start + i + 1];
            var hash = 0x811c9dc5L & 0x7fffffffL;
            for (var k = from; k < end; k++) {
                hash = ((hash ^ (bytes[k] & 0xff)) * 0x01000193L) & 0x7fffffffL;
            }
            final var code32 = (int) hash;
            var slot = code32 & (slots.length - 1);
            while (true) {
                final var code = slots[slot];
                if (code < 0) {
                    if (distinct == firsts.length) {
                        firsts = Arrays.copyOf(firsts, firsts.length * 2);
                        hashes = Arrays.copyOf(hashes, hashes.length * 2);
                    }
                    firsts[distinct] = i;
                    hashes[distinct] = code32;
                    slots[slot] = distinct;
                    codes[i] = distinct++;
                    if (distinct * 2 > slots.length) {
                        slots = new int[slots.length * 2];
                        Arrays.fill(slots, -1);
                        for (var c = 0; c < distinct; c++) {
                            if (c == none) {
                                continue;
                            }
                            var s = hashes[c] & (slots.length - 1);
                            while (slots[s] >= 0) {
                                s = (s + 1) & (slots.length - 1);
                            }
                            slots[s] = c;
                        }
                    }
                    break;
                }
                if (code != none && hashes[code] == code32 && order(bytes, offsets[start + firsts[code]],
                        offsets[start + firsts[code] + 1], bytes, from, end) == 0) {
                    codes[i] = code;
                    break;
                }
                slot = (slot + 1) & (slots.length - 1);
            }
        }
        return new Codes(codes, Arrays.copyOf(firsts, distinct));
    }

    /**
     * The values, decoding each distinct value once and sharing that {@link String} across its rows.
     *
     * @return an unmodifiable list of {@link #size()} strings, null for a null row, equal values sharing one instance
     */
    public List<String> interned() {
        final var encoded = encode();
        final var distinct = new String[encoded.firsts().length];
        for (var c = 0; c < distinct.length; c++) {
            final var first = encoded.firsts()[c];
            distinct[c] = absent(first) ? null : decode(first);
        }
        final var out = new ArrayList<String>(size());
        for (final var code : encoded.codes()) {
            out.add(distinct[code]);
        }
        return Collections.unmodifiableList(out);
    }

    /**
     * Rows {@code indices} in order; a negative index gives a null row.
     *
     * @param indices row positions below {@code size()}, in output order, or negative for a null row
     * @return a column of {@code indices.length} rows, nullable when this column is or any index is negative
     */
    public StringColumn gather(final int[] indices) {
        final var count = indices.length;
        final var targets = new int[count + 1];
        var size = 0L;
        var padded = false;
        for (var i = 0; i < count; i++) {
            final var row = indices[i];
            if (row >= size()) {
                throw new IndexOutOfBoundsException("Index " + row + " out of range [0, " + size() + ")");
            }
            if (row < 0) {
                padded = true;
            } else {
                size += offsets[start + row + 1] - offsets[start + row];
                fits(size);
            }
            targets[i + 1] = (int) size;
        }
        final var out = new byte[(int) size];
        final var flag = nullable || padded;
        final var bits = flag ? Bitmap.allocate(count) : null;
        for (var i = 0; i < count; i++) {
            final var row = indices[i];
            if (row < 0 || absent(row)) {
                Bitmap.set(bits, i);
            } else {
                System.arraycopy(bytes, offsets[start + row], out, targets[i], targets[i + 1] - targets[i]);
            }
        }
        return new StringColumn(name, targets, out, bits, flag);
    }

    private void fits(final long size) {
        if (size > MAX) {
            throw new IllegalArgumentException("Column \"" + name + "\" holds more than " + MAX + " bytes of strings");
        }
    }

    /**
     * The offsets, for {@link Installer}.
     */
    int[] offsets() {
        return offsets;
    }

    /**
     * The first row's index in {@link #offsets} and {@link #bitmap}, for {@link Installer}.
     */
    int start() {
        return start;
    }

    /**
     * The UTF-8 bytes, for {@link Installer}.
     */
    byte[] bytes() {
        return bytes;
    }

    /**
     * The null bitmap, or null, for {@link Installer}.
     */
    byte[] bitmap() {
        return bitmap;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public DataType type() {
        return DataType.STRING;
    }

    @Override
    public boolean nullable() {
        return nullable;
    }

    @Override
    public int size() {
        return size;
    }

    @Override
    public boolean nulls() {
        return nulls;
    }

    @Override
    public boolean isNull(final int index) {
        Objects.checkIndex(index, size());
        return absent(index);
    }

    @Override
    public Object value(final int index) {
        return toString(index);
    }

    @Override
    public List<Object> values() {
        final var out = new Object[size()];
        for (var i = 0; i < out.length; i++) {
            out[i] = absent(i) ? null : decode(i);
        }
        return Collections.unmodifiableList(Arrays.asList(out));
    }

    @Override
    public StringColumn slice(final int from, final int end) {
        Objects.checkFromToIndex(from, end, size());
        return new StringColumn(name, offsets, bytes, bitmap, nullable, start + from, end - from);
    }

    @Override
    public StringColumn slice(final int from) {
        return slice(from, size());
    }

    @Override
    public StringColumn filter(final int[] indices) {
        final var count = indices.length;
        final var targets = new int[count + 1];
        var size = 0L;
        for (var i = 0; i < count; i++) {
            final var row = start + Objects.checkIndex(indices[i], size());
            size += offsets[row + 1] - offsets[row];
            fits(size);
            targets[i + 1] = (int) size;
        }
        final var out = new byte[(int) size];
        final var bits = bitmap == null ? null : Bitmap.allocate(count);
        for (var i = 0; i < count; i++) {
            final var row = indices[i];
            System.arraycopy(bytes, offsets[start + row], out, targets[i], targets[i + 1] - targets[i]);
            if (absent(row)) {
                Bitmap.set(bits, i);
            }
        }
        return new StringColumn(name, targets, out, bits, nullable);
    }

    @Override
    public StringColumn withName(final String value) {
        return new StringColumn(value, offsets, bytes, bitmap, nullable, start, size);
    }

    @Override
    public long memory() {
        return offsets[start + size] - offsets[start] + 4L * (size + 1) + (bitmap == null ? 0 : Bitmap.bytes(size));
    }

    /**
     * Empty, as for any non-numeric column.
     */
    @Override
    public Optional<ColumnStats> stats() {
        return Optional.empty();
    }

    @Override
    public String toString() {
        return "StringColumn(" + name + ", " + size() + " rows)";
    }
}
