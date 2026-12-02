package org.libdbm.bigdata.format.parquet.internal.encoding;

import org.libdbm.bigdata.format.parquet.internal.thrift.DataPageHeader;
import org.libdbm.bigdata.format.parquet.internal.thrift.DictionaryPageHeader;
import org.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import org.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;

/**
 * Encodes a column's values into pages. A dictionary-encoded column is one dictionary
 * page of PLAIN values and one data page of indices; any other column is version 1 data pages, each ending at
 * {@link #SIZE} estimated bytes or {@code SIZE / 8} values, whichever comes first, and for a repeated column at the
 * next record's start after that. Every data page starts with its repetition levels, then its definition levels, when
 * the column has them, each as a length-prefixed RLE/bit-packed hybrid run.
 */
public final class Encoder {

    /**
     * The bytes a page holds before the next begins, 1 MiB.
     */
    public static final int SIZE = 1024 * 1024;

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
     * @return the pages, the dictionary first when there is one
     */
    public static List<Page> encode(final ParquetType type, final Encoding encoding, final List<Object> values,
                                    final int[] repetitions, final int repeat, final int[] definitions, final int width) {
        if (encoding == Encoding.RLE_DICTIONARY || encoding == Encoding.PLAIN_DICTIONARY) {
            return dictionary(type, values, repetitions, repeat, definitions, width);
        }
        if (values.isEmpty()) {
            return List.of(page(type, encoding, values, repetitions, repeat, definitions, width));
        }
        final var pages = new ArrayList<Page>();
        var offset = 0;
        while (offset < values.size()) {
            var end = offset;
            var bytes = 0L;
            final var most = Math.min(values.size(), offset + SIZE / 8);
            while (end < most && (end == offset || bytes < SIZE)) {
                bytes += size(values.get(end));
                end++;
            }
            // A repeated column's page ends where a record starts.
            if (repetitions != null) {
                while (end < values.size() && repetitions[end] != 0) {
                    end++;
                }
            }
            pages.add(page(type, encoding, values.subList(offset, end), slice(repetitions, offset, end), repeat,
                    slice(definitions, offset, end), width));
            offset = end;
        }
        return pages;
    }

    /**
     * One dictionary page of the distinct values, in order of first appearance, and one data page of their indices,
     * prefixed by the index bit width.
     */
    private static List<Page> dictionary(final ParquetType type, final List<Object> values, final int[] repetitions,
                                         final int repeat, final int[] definitions, final int width) {
        final var dictionary = new LinkedHashMap<Object, Integer>();
        final var indices = new ArrayList<Integer>();
        for (final var value : values) {
            if (value != null) {
                indices.add(dictionary.computeIfAbsent(value, key -> dictionary.size()));
            }
        }
        final var keys = new ArrayList<Object>(dictionary.keySet());
        final var entries = new Page(Plain.encode(type, keys), keys.size(), Encoding.PLAIN, true);
        final var bits = keys.size() <= 1 ? 0 : 32 - Integer.numberOfLeadingZeros(keys.size() - 1);
        final var out = new ByteArrayOutputStream();
        if (repetitions != null) {
            out.writeBytes(levels(repetitions, repeat));
        }
        if (definitions != null) {
            out.writeBytes(levels(definitions, width));
        }
        out.write(bits);
        out.writeBytes(RLE.encode(indices.stream().mapToInt(Integer::intValue).toArray(), bits));
        return List.of(entries, new Page(out.toByteArray(), values.size(), Encoding.RLE_DICTIONARY, false));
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
