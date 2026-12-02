package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.encoding.Decoder;
import com.libdbm.bigdata.format.parquet.internal.encoding.Dictionary;

import java.util.Arrays;

/**
 * The values of a flat fixed-length column's data pages, end to end in one buffer, a page at a time, with a null
 * flag a row: the bytes of a {@code FIXED_LEN_BYTE_ARRAY} column that reads as BINARY or UUID, handed out as a
 * {@code FixedColumn} with no object a value. A PLAIN page's values are copied as they are
 * stored and a dictionary page's from its entries; any other encoding goes through the boxed decode.
 */
final class Fixed {

    private final DataType type;
    private final int width;
    private final int definition;
    private byte[] data = new byte[0];
    private byte[] nulls = new byte[0];
    private int rows;

    /**
     * An empty accumulator of values of {@code type}, BINARY or UUID (of width 16), {@code width} bytes each, in a
     * column of maximum definition level {@code definition}.
     */
    Fixed(final DataType type, final int width, final int definition) {
        this.type = type;
        this.width = width;
        this.definition = definition;
    }

    /**
     * The rows held.
     */
    int rows() {
        return rows;
    }

    /**
     * Appends the rows of the data page {@code header} and {@code page} hold, decoded by {@code decoder}, which holds
     * the chunk's dictionary when it has one. Throws {@link Malformed} for a page shorter than its values, a missing
     * dictionary or an index outside it, or a value of another width.
     */
    void page(final Decoder decoder, final Pages.Page page) {
        final var body = decoder.body(page.header(), page.data());
        final var levels = body.definitions();
        final var count = levels == null ? body.values() : levels.length;
        final var present = body.present();
        final var values = new byte[present * width];
        switch (body.encoding()) {
            case PLAIN -> {
                if ((long) present * width > body.length()) {
                    // As the boxed decode reports a page that ends early.
                    throw Malformed.corrupt("Truncated page: expected " + present + " values but ran out of data at "
                            + body.length() / width);
                }
                System.arraycopy(body.data(), body.offset(), values, 0, values.length);
            }
            case PLAIN_DICTIONARY, RLE_DICTIONARY -> {
                final var dictionary = decoder.dictionary();
                if (dictionary == null) {
                    throw Malformed.corrupt("Dictionary encoding without dictionary page");
                }
                final var indices = new int[present];
                final var read = Dictionary.indices(body.data(), body.offset(), body.length(), present, indices);
                if (read < present) {
                    throw Malformed.corrupt("Dictionary index run shorter than declared: " + read + " < " + present);
                }
                for (var i = 0; i < present; i++) {
                    put(dictionary.value(indices[i]), values, i);
                }
            }
            default -> {
                // The boxed decode, one array a value: its values, nulls among them, are the page's rows.
                final var boxed = decoder.decode(page.header(), page.data()).values();
                reserve(boxed.size());
                for (final var value : boxed) {
                    nulls[rows] = (byte) (value == null ? 1 : 0);
                    if (value != null) {
                        put(value, data, rows);
                    }
                    rows++;
                }
                return;
            }
        }
        reserve(count);
        if (levels == null || present == count) {
            System.arraycopy(values, 0, data, rows * width, values.length);
            Arrays.fill(nulls, rows, rows + count, (byte) 0);
        } else {
            var next = 0;
            for (var i = 0; i < count; i++) {
                if (levels[i] == definition) {
                    System.arraycopy(values, next++ * width, data, (rows + i) * width, width);
                    nulls[rows + i] = 0;
                } else {
                    nulls[rows + i] = 1;
                }
            }
        }
        rows += count;
    }

    /**
     * Copies {@code value}, which must be a {@code byte[]} of {@link #width}, to place {@code index} of {@code out}.
     */
    private void put(final Object value, final byte[] out, final int index) {
        if (!(value instanceof byte[] bytes) || bytes.length != width) {
            throw Malformed.corrupt("Parquet fixed-length column of width " + width + " holds a value of "
                    + (value instanceof byte[] bytes ? bytes.length + " bytes" : value));
        }
        System.arraycopy(bytes, 0, out, index * width, width);
    }

    /**
     * Makes room for {@code count} more rows, doubling.
     */
    private void reserve(final int count) {
        final var needed = (long) rows + count;
        if (needed <= nulls.length) {
            return;
        }
        final var size = Math.max(needed, Math.min(2L * nulls.length, Columns.LONGEST));
        if (size * width > Columns.LONGEST) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Parquet fixed-length column holds more than a column "
                    + "can: " + needed + " values of " + width + " bytes"));
        }
        data = Arrays.copyOf(data, (int) size * width);
        nulls = Arrays.copyOf(nulls, (int) size);
    }

    /**
     * Rows {@code start} to {@code start + count} as a column named {@code name}, nullable when {@code nullable} or a
     * row is null.
     */
    Column slice(final int start, final int count, final String name, final Access access, final boolean nullable) {
        final var out = Arrays.copyOfRange(data, start * width, (start + count) * width);
        byte[] bitmap = nullable ? new byte[(count + 7) >> 3] : null;
        for (var i = 0; i < count; i++) {
            if (nulls[start + i] != 0) {
                if (bitmap == null) {
                    bitmap = new byte[(count + 7) >> 3];
                }
                bitmap[i >> 3] |= (byte) (1 << (i & 7));
            }
        }
        return access.fixed(name, type, width, out, bitmap);
    }

    /**
     * Drops the first {@code count} rows.
     */
    void drop(final int count) {
        System.arraycopy(data, count * width, data, 0, (rows - count) * width);
        System.arraycopy(nulls, count, nulls, 0, rows - count);
        rows -= count;
    }
}
