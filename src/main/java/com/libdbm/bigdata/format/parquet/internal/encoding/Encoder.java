package com.libdbm.bigdata.format.parquet.internal.encoding;

import com.libdbm.bigdata.format.parquet.internal.thrift.DataPageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.DictionaryPageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.IntToLongFunction;

/**
 * Encodes a column's values into pages, each a version 1 data page ending at {@code split} estimated bytes, and for a
 * repeated column at the next record's start after that. A PLAIN or DELTA page also ends at {@code split / 8} values,
 * whichever comes first. A dictionary-encoded column is one dictionary page of PLAIN values, then data pages of
 * indices, whose bytes are estimated as their packed bits, at least one a value. Every data page starts with its
 * repetition levels, then its definition levels, when the column has them, each as a length-prefixed RLE/bit-packed
 * hybrid run.
 */
public final class Encoder {

    private Encoder() {
    }

    /**
     * The bytes {@code value} takes in a PLAIN page, estimated without encoding it. Text
     * counts one byte a UTF-16 unit, which is exact for ASCII.
     *
     * @param value the value, or null
     * @return the estimate
     */
    public static int size(final Object value) {
        return switch (value) {
            case null -> 0;
            case String text -> 4 + text.length();
            case byte[] bytes -> 4 + bytes.length;
            case List<?> list -> 4 + list.size() * 8;
            default -> 8;
        };
    }

    /**
     * {@code values} as pages in {@code encoding}.
     *
     * @param type        the physical type
     * @param encoding    PLAIN, DELTA_BINARY_PACKED, or a dictionary encoding
     * @param values      the values in their physical form, null for a null row
     * @param repetitions each value's repetition level, or null for a column that does not repeat
     * @param repeat      the bit width of the repetition levels
     * @param definitions each value's definition level, or null for a required column
     * @param width       the bit width of the definition levels
     * @param split       the estimated bytes at which a new page starts, at least 1
     * @return the pages, the dictionary first when there is one
     */
    public static List<Page> encode(final ParquetType type, final Encoding encoding, final List<Object> values,
            final int[] repetitions, final int repeat, final int[] definitions, final int width, final long split) {
        if (encoding == Encoding.RLE_DICTIONARY || encoding == Encoding.PLAIN_DICTIONARY) {
            return dictionary(type, values, repetitions, repeat, definitions, width, split);
        }
        if (values.isEmpty()) {
            return List.of(page(type, encoding, values, repetitions, repeat, definitions, width));
        }
        final var pages = new ArrayList<Page>();
        final var most = Math.max(1, split / 8);
        var offset = 0;
        while (offset < values.size()) {
            final var end = end(offset, values.size(), most, split, repetitions, at -> size(values.get(at)));
            pages.add(page(type, encoding, values.subList(offset, end), slice(repetitions, offset, end), repeat,
                    slice(definitions, offset, end), width));
            offset = end;
        }
        return pages;
    }

    /**
     * Where the page starting at {@code offset} ends: past at most {@code most} values, once their {@code cost}
     * reaches {@code limit}, with at least one value; and for a repeated column at the next record's start after that.
     */
    private static int end(final int offset, final int count, final long most, final long limit,
            final int[] repetitions, final IntToLongFunction cost) {
        final var last = (int) Math.min(count, offset + most);
        var end = offset;
        var used = 0L;
        while (end < last && (end == offset || used < limit)) {
            used += cost.applyAsLong(end);
            end++;
        }
        // A repeated column's page ends where a record starts.
        if (repetitions != null) {
            while (end < count && repetitions[end] != 0) {
                end++;
            }
        }
        return end;
    }

    /**
     * One dictionary page of the distinct values, in order of first appearance, and data pages of their indices, each
     * prefixed by the index bit width, which every page shares.
     */
    private static List<Page> dictionary(final ParquetType type, final List<Object> values, final int[] repetitions,
            final int repeat, final int[] definitions, final int width, final long split) {
        final var dictionary = new LinkedHashMap<Object, Integer>();
        // Each value's index, -1 for a null.
        final var codes = new int[values.size()];
        for (var i = 0; i < codes.length; i++) {
            final var value = values.get(i);
            codes[i] = value == null ? -1 : dictionary.computeIfAbsent(value, key -> dictionary.size());
        }
        final var keys = new ArrayList<Object>(dictionary.keySet());
        final var pages = new ArrayList<Page>();
        pages.add(new Page(Plain.encode(type, keys), keys.size(), Encoding.PLAIN, true));
        final var bits = keys.size() <= 1 ? 0 : 32 - Integer.numberOfLeadingZeros(keys.size() - 1);
        final var limit = Math.min(split, Long.MAX_VALUE / 8) * 8;
        final var each = Math.max(bits, 1);
        var offset = 0;
        do {
            final var end = end(offset, codes.length, codes.length, limit, repetitions, at -> each);
            final var out = new ByteArrayOutputStream();
            if (repetitions != null) {
                out.writeBytes(levels(slice(repetitions, offset, end), repeat));
            }
            if (definitions != null) {
                out.writeBytes(levels(slice(definitions, offset, end), width));
            }
            out.write(bits);
            out.writeBytes(RLE.encode(Arrays.stream(codes, offset, end).filter(code -> code >= 0).toArray(), bits));
            pages.add(new Page(out.toByteArray(), end - offset, Encoding.RLE_DICTIONARY, false));
            offset = end;
        } while (offset < codes.length);
        return pages;
    }

    /**
     * One data page.
     */
    private static Page page(final ParquetType type, final Encoding encoding, final List<Object> values,
            final int[] repetitions, final int repeat, final int[] definitions, final int width) {
        final var out = new ByteArrayOutputStream();
        if (repetitions != null) {
            out.writeBytes(levels(repetitions, repeat));
        }
        if (definitions != null) {
            out.writeBytes(levels(definitions, width));
        }
        if (encoding == Encoding.DELTA_BINARY_PACKED) {
            out.writeBytes(Delta.encode(values.stream().filter(value -> value != null)
                    .mapToLong(value -> (Long) value).toArray(), type));
        } else {
            out.writeBytes(Plain.encode(type, values));
        }
        return new Page(out.toByteArray(), values.size(), encoding, false);
    }

    private static int[] slice(final int[] levels, final int start, final int end) {
        return levels == null ? null : Arrays.copyOfRange(levels, start, end);
    }

    /**
     * {@code levels} as a hybrid run prefixed by its 4-byte little-endian length.
     *
     * @param levels the levels
     * @param width  their bit width
     * @return the length and the run
     */
    public static byte[] levels(final int[] levels, final int width) {
        final var body = RLE.encode(levels, width);
        return ByteBuffer.allocate(4 + body.length).order(ByteOrder.LITTLE_ENDIAN).putInt(body.length).put(body)
                .array();
    }

    /**
     * An encoded page, before compression.
     *
     * @param data       the page's bytes
     * @param values     the number of values, nulls included
     * @param encoding   the encoding of its values
     * @param dictionary whether it is the dictionary page
     */
    public record Page(byte[] data, int values, Encoding encoding, boolean dictionary) {

        /**
         * The header of a data page.
         *
         * @return the version 1 data page header, its levels RLE
         */
        public DataPageHeader header() {
            return new DataPageHeader(values, encoding, Encoding.RLE, Encoding.RLE, null);
        }

        /**
         * The header of the dictionary page.
         *
         * @return the dictionary page header, its values PLAIN
         */
        public DictionaryPageHeader entries() {
            return new DictionaryPageHeader(values, Encoding.PLAIN, null);
        }
    }
}
