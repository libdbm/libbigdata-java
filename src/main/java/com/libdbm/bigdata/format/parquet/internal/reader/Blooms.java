package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.internal.Bloom;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.thrift.BloomHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.compress.hash.XXH64;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * A column chunk's bloom filter, and a filter's literal in the form it is probed with: the
 * XXH64 of the value's plain encoding. A literal is probed only where its encoding is one: an integer in an INT32 or
 * INT64 column of its width, a float or double other than zero and NaN (whose encodings are not one a value), text in
 * a string column and bytes in a binary one; any other leaves the row group to its statistics.
 */
final class Blooms {

    // The largest filter read: one past it prunes nothing, so a lookup's memory stays bounded.
    private static final int LARGEST = 16 << 20;

    private Blooms() {
    }

    /**
     * The hash {@code value} is probed with in a column of {@code element}, or null when it is not probed.
     *
     * @param value   the filter's literal
     * @param element the column
     * @return the XXH64 of its plain encoding, or null
     */
    static Long hash(final Object value, final SchemaElement element) {
        if (value == null || element.type() == null || Converter.unsigned(element) != null) {
            return null;
        }
        final var type = Converter.type(element);
        final byte[] plain = switch (element.type()) {
            case INT32 -> type == DataType.INT8 || type == DataType.INT16 || type == DataType.INT32
                    ? integer(value, Integer.MIN_VALUE, Integer.MAX_VALUE, 4) : null;
            case INT64 -> type == DataType.INT64 ? integer(value, Long.MIN_VALUE, Long.MAX_VALUE, 8) : null;
            case FLOAT -> type == DataType.FLOAT32 && value instanceof Number number ? single(number) : null;
            case DOUBLE -> type == DataType.FLOAT64 && value instanceof Number number ? twice(number) : null;
            case BYTE_ARRAY -> switch (value) {
                case String text when type == DataType.STRING -> text.getBytes(StandardCharsets.UTF_8);
                case byte[] bytes when type == DataType.BINARY -> bytes;
                default -> null;
            };
            case FIXED_LEN_BYTE_ARRAY -> type == DataType.UUID ? uuid(value)
                    : value instanceof byte[] bytes && element.length() != null && bytes.length == element.length()
                            && type == DataType.BINARY ? bytes : null;
            default -> null;
        };
        return plain == null ? null : XXH64.hash(plain, 0, plain.length, 0);
    }

    /**
     * The 16 bytes of a UUID literal: a {@link UUID}, its text, or the bytes themselves; null for anything else.
     */
    private static byte[] uuid(final Object value) {
        return switch (value) {
            case UUID uuid -> Conversions.bytes(uuid);
            case String text -> Conversions.uuid(text).map(Conversions::bytes).orElse(null);
            case byte[] bytes when bytes.length == 16 -> bytes;
            default -> null;
        };
    }

    /**
     * An integral literal within {@code low} and {@code high} as its {@code width} little-endian bytes.
     */
    private static byte[] integer(final Object value, final long low, final long high, final int width) {
        if (!(value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte)) {
            return null;
        }
        final var number = ((Number) value).longValue();
        if (number < low || number > high) {
            return null;
        }
        final var out = ByteBuffer.allocate(width).order(ByteOrder.LITTLE_ENDIAN);
        return width == 4 ? out.putInt((int) number).array() : out.putLong(number).array();
    }

    /**
     * A literal a FLOAT column can hold exactly, as its 4 bytes; null for zero, NaN or one it cannot.
     */
    private static byte[] single(final Number number) {
        final var value = number.doubleValue();
        final var narrow = (float) value;
        if (value == 0 || Double.isNaN(value) || narrow != value) {
            return null;
        }
        return ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(Float.floatToRawIntBits(narrow)).array();
    }

    /**
     * A literal as a DOUBLE's 8 bytes; null for zero and NaN.
     */
    private static byte[] twice(final Number number) {
        final var value = number.doubleValue();
        if (value == 0 || Double.isNaN(value)) {
            return null;
        }
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(Double.doubleToRawLongBits(value))
                .array();
    }

    /**
     * The bloom filter of the chunk {@code metadata} describes, or null when it has none, its algorithm, hash or
     * compression is not the format's one, or it passes {@link #LARGEST}. Throws {@link Malformed} (CORRUPT) for a
     * filter that runs past the file or its stated length, or is not of 32-byte blocks.
     *
     * @param input    the file
     * @param metadata the chunk's metadata
     * @return the filter, or null
     */
    static Bloom load(final Input input, final ColumnMetaData metadata) {
        final var offset = metadata.bloomOffset();
        if (offset == null) {
            return null;
        }
        final var size = input.length();
        final var length = metadata.bloomLength();
        if (offset < 0 || offset >= size || length != null && (length <= 0 || offset + length > size)) {
            throw Malformed.corrupt("A Parquet bloom filter at " + offset + " runs past the file");
        }
        // The header is a few bytes, which 64 hold: only they are read before the filter's size is known and capped,
        // whatever length the metadata states.
        final var head = Malformed.unwrap(input.read(offset, (int) Math.min(Math.min(64, size - offset),
                length != null ? length : Long.MAX_VALUE)));
        final var reader = new CompactReader(head);
        final BloomHeader header;
        try {
            header = BloomHeader.read(reader);
        } catch (final IndexOutOfBoundsException | IllegalArgumentException error) {
            throw Malformed.corrupt("A Parquet bloom filter's header at " + offset + " is damaged");
        }
        if (!header.known() || header.bytes() > LARGEST) {
            return null;
        }
        final var start = reader.consumed();
        if (header.bytes() <= 0 || header.bytes() % 32 != 0 || offset + start + header.bytes() > size
                || length != null && start + header.bytes() > length) {
            throw Malformed.corrupt("A Parquet bloom filter of " + header.bytes() + " bytes at " + offset
                    + " is damaged");
        }
        final var bits = Malformed.unwrap(input.read(offset + start, header.bytes()));
        if (bits.length != header.bytes()) {
            throw Malformed.corrupt("A Parquet bloom filter of " + header.bytes() + " bytes at " + offset
                    + " is damaged");
        }
        return Bloom.of(bits);
    }
}
