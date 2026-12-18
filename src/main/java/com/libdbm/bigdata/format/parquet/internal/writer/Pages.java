package com.libdbm.bigdata.format.parquet.internal.writer;

import com.libdbm.bigdata.core.internal.Bloom;
import com.libdbm.bigdata.core.internal.Checksums;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.Codecs;
import com.libdbm.bigdata.format.parquet.internal.encoding.Encoder;
import com.libdbm.bigdata.format.parquet.internal.encoding.Encoder.Page;
import com.libdbm.bigdata.format.parquet.internal.encoding.Plain;
import com.libdbm.bigdata.format.parquet.internal.thrift.BloomHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnIndex;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.OffsetIndex;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Statistics;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.compress.Codec;
import com.libdbm.compress.hash.XXH64;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * Writes one column chunk's pages and describes them. Each page is compressed with the
 * options' codec, given a CRC32 of its stored bytes when {@link ParquetOptions#checksums}, and written after its
 * header. The chunk's statistics, when {@link ParquetOptions#statistics}, are the null count and the minimum and
 * maximum in the type's defined order: signed integers, floats without NaN (infinities kept), unsigned bytes for a
 * byte array (binary never stringified), and for a fixed-length byte array signed two's complement for a decimal and
 * unsigned bytes otherwise (a UUID, a fixed binary).
 */
final class Pages {

    private final Output output;
    private final CompressionCodec type;
    private final Codec codec;
    private final ParquetOptions options;
    private long uncompressed;
    private long compressed;

    /**
     * The page indexes of the chunk last written, or null when they are not written.
     */
    private Indexes indexes;

    /**
     * A writer of one chunk's pages to {@code output}.
     */
    Pages(final Output output, final ParquetOptions options) {
        this.output = output;
        this.type = Codecs.codec(options.compression());
        this.codec = Codecs.codec(type, Long.MAX_VALUE, options.level());
        this.options = options;
    }

    /**
     * The column index of pages with {@code bounds}, each of {@code sizes} values: a page of only NULLs is a null page
     * with empty bounds; null when a page with a value has no min or max (a type without an order, or floats all
     * NaN). The bounds are written whole, never truncated, and their order as unordered.
     */
    private static ColumnIndex index(final List<Statistics> bounds, final List<Integer> sizes) {
        final var empty = new ArrayList<Boolean>();
        final var mins = new ArrayList<byte[]>();
        final var maxes = new ArrayList<byte[]>();
        final var counts = new ArrayList<Long>();
        for (var i = 0; i < bounds.size(); i++) {
            final var page = bounds.get(i);
            final var nulls = page == null ? 0L : page.nulls();
            final var none = nulls == sizes.get(i);
            if (!none && (page.minValue() == null || page.maxValue() == null)) {
                return null;
            }
            empty.add(none);
            mins.add(none ? new byte[0] : page.minValue());
            maxes.add(none ? new byte[0] : page.maxValue());
            counts.add(nulls);
        }
        return new ColumnIndex(empty, mins, maxes, 0, counts);
    }

    /**
     * The bloom filter of {@code values}' non-null values, sized from how many distinct ones there are for a 1%
     * false-positive rate, at most 1 MiB: each the XXH64 of its plain encoding.
     */
    private static Bloom bloom(final ParquetType physical, final List<Object> values) {
        final var hashes = new HashSet<Long>();
        for (final var value : values) {
            if (value != null) {
                final var plain = plain(physical, value);
                hashes.add(XXH64.hash(plain, 0, plain.length, 0));
            }
        }
        final var filter = Bloom.sized(hashes.size(), 0.01, 1 << 20);
        hashes.forEach(filter::insert);
        return filter;
    }

    /**
     * {@code value}'s plain encoding in a column of {@code physical}, as a bloom filter hashes it.
     */
    private static byte[] plain(final ParquetType physical, final Object value) {
        return switch (physical) {
            case INT32 -> ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(((Number) value).intValue())
                    .array();
            case INT64 -> ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(((Number) value).longValue())
                    .array();
            case FLOAT -> ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                    .putInt(Float.floatToRawIntBits(((Number) value).floatValue())).array();
            case DOUBLE -> ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                    .putLong(Double.doubleToRawLongBits(((Number) value).doubleValue())).array();
            default -> value instanceof String text ? text.getBytes(StandardCharsets.UTF_8) : (byte[]) value;
        };
    }

    /**
     * The statistics of {@code values}, in one pass. Null for no values. The legacy
     * minimum and maximum are mirrored into the current fields, so other readers prune with them.
     *
     * @param type   the physical type
     * @param values the physical values, null for a null row
     * @param signed whether fixed-length bytes order as signed two's complement (a decimal), else unsigned
     * @return the statistics, or null
     */
    static Statistics statistics(final ParquetType type, final List<Object> values, final boolean signed) {
        if (values.isEmpty()) {
            return null;
        }
        var nulls = 0L;
        byte[] min = null;
        byte[] max = null;
        switch (type) {
            case BOOLEAN -> {
                var anyFalse = false;
                var anyTrue = false;
                for (final var value : values) {
                    if (value == null) {
                        nulls++;
                    } else if ((Boolean) value) {
                        anyTrue = true;
                    } else {
                        anyFalse = true;
                    }
                }
                if (anyFalse || anyTrue) {
                    min = new byte[]{(byte) (anyFalse ? 0 : 1)};
                    max = new byte[]{(byte) (anyTrue ? 1 : 0)};
                }
            }
            case INT32, INT64 -> {
                Long low = null;
                Long high = null;
                for (final var value : values) {
                    if (value == null) {
                        nulls++;
                        continue;
                    }
                    final var integer = (Long) value;
                    if (low == null || integer < low) {
                        low = integer;
                    }
                    if (high == null || integer > high) {
                        high = integer;
                    }
                }
                if (low != null) {
                    min = type == ParquetType.INT32 ? int32(low) : int64(low);
                    max = type == ParquetType.INT32 ? int32(high) : int64(high);
                }
            }
            case FLOAT, DOUBLE -> {
                // NaN is left out (it has no place in the order); infinities count.
                Double low = null;
                Double high = null;
                for (final var value : values) {
                    if (value == null) {
                        nulls++;
                        continue;
                    }
                    final var number = (Double) value;
                    if (number.isNaN()) {
                        continue;
                    }
                    if (low == null || number < low) {
                        low = number;
                    }
                    if (high == null || number > high) {
                        high = number;
                    }
                }
                if (low != null) {
                    // A zero min is written -0.0 and a zero max +0.0, as the Parquet spec asks, so a reader that
                    // orders the zeros finds both inside the bounds.
                    if (low == 0.0) {
                        low = -0.0;
                    }
                    if (high == 0.0) {
                        high = 0.0;
                    }
                    min = type == ParquetType.FLOAT ? float32(low) : float64(low);
                    max = type == ParquetType.FLOAT ? float32(high) : float64(high);
                }
            }
            case BYTE_ARRAY -> {
                for (final var value : values) {
                    if (value == null) {
                        nulls++;
                        continue;
                    }
                    final var bytes = Plain.bytes(value);
                    if (min == null || Arrays.compareUnsigned(bytes, min) < 0) {
                        min = bytes;
                    }
                    if (max == null || Arrays.compareUnsigned(bytes, max) > 0) {
                        max = bytes;
                    }
                }
            }
            case FIXED_LEN_BYTE_ARRAY -> {
                // Big-endian bytes; a decimal's are two's complement, so its first byte compares signed.
                final Comparator<byte[]> order = (a, b) -> signed && a.length > 0 && b.length > 0 && a[0] != b[0]
                        ? a[0] - b[0] : Arrays.compareUnsigned(a, b);
                for (final var value : values) {
                    if (value == null) {
                        nulls++;
                        continue;
                    }
                    final var bytes = (byte[]) value;
                    if (min == null || order.compare(bytes, min) < 0) {
                        min = bytes;
                    }
                    if (max == null || order.compare(bytes, max) > 0) {
                        max = bytes;
                    }
                }
            }
            default -> {
                for (final var value : values) {
                    if (value == null) {
                        nulls++;
                    }
                }
            }
        }
        return new Statistics(max, min, nulls, null, max, min);
    }

    private static ByteBuffer little(final int size) {
        return ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static byte[] int32(final long value) {
        return little(4).putInt(Plain.int32(value)).array();
    }

    private static byte[] int64(final long value) {
        return little(8).putLong(value).array();
    }

    private static byte[] float32(final double value) {
        return little(4).putFloat((float) value).array();
    }

    private static byte[] float64(final double value) {
        return little(8).putDouble(value).array();
    }

    /**
     * Writes {@code values} as pages in {@code encoding} and describes the chunk. The
     * chunk's encodings are RLE (its levels'), then the dictionary's two when it has a dictionary page, else
     * {@code encoding}; its sizes count
     * each page's bytes before compression, and its headers and stored bytes after. A nested
     * leaf's values are slot-aligned, nulls included, so its value count and statistics count every slot. A
     * {@code signed} column's fixed-length bytes order as two's complement (a decimal), any other's as unsigned bytes.
     */
    ColumnMetaData write(final List<String> path, final ParquetType physical, final List<Object> values,
            final Encoding encoding, final int[] repetitions, final int repeat, final int[] definitions,
            final int width, final boolean signed) {
        final var start = output.position();
        Long dictionary = null;
        Long data = null;
        final var places = new ArrayList<OffsetIndex.Location>();
        final var bounds = new ArrayList<Statistics>();
        final var sizes = new ArrayList<Integer>();
        // The values the data pages so far hold, and the records they start.
        var at = 0;
        var rows = 0L;
        for (final Page page : Encoder.encode(physical, encoding, values, repetitions, repeat, definitions,
                width, options.split())) {
            final var position = output.position();
            if (page.dictionary()) {
                dictionary = position;
            } else if (data == null) {
                data = position;
            }
            write(page);
            if (!page.dictionary() && options.indexes()) {
                places.add(new OffsetIndex.Location(position, (int) (output.position() - position), rows));
                bounds.add(statistics(physical, values.subList(at, at + page.values()), signed));
                sizes.add(page.values());
                for (var i = at; i < at + page.values(); i++) {
                    if (repetitions == null || repetitions[i] == 0) {
                        rows++;
                    }
                }
                at += page.values();
            }
        }
        indexes = options.indexes() ? new Indexes(index(bounds, sizes), new OffsetIndex(places)) : null;
        // RLE first, which every data page names for its levels, as pyarrow lists them; then the values' encodings.
        final var encodings = new LinkedHashSet<Encoding>();
        encodings.add(Encoding.RLE);
        encodings.addAll(dictionary != null ? List.of(Encoding.RLE_DICTIONARY, Encoding.PLAIN) : List.of(encoding));
        final var statistics = options.statistics() ? statistics(physical, values, signed) : null;
        // A named column's bloom filter, after its pages and outside them.
        Long bloomOffset = null;
        Integer bloomLength = null;
        if (physical != ParquetType.BOOLEAN && options.blooms().contains(String.join(".", path))) {
            final var filter = bloom(physical, values);
            final var writer = new CompactWriter();
            new BloomHeader(filter.words().length * 4, true).write(writer);
            final var header = writer.bytes();
            final var bits = filter.bytes();
            bloomOffset = output.position();
            Malformed.unwrap(output.write(header));
            Malformed.unwrap(output.write(bits));
            bloomLength = header.length + bits.length;
        }
        return new ColumnMetaData(physical, List.copyOf(encodings), List.copyOf(path), type, values.size(),
                uncompressed, compressed, null, data != null ? data : start, null, dictionary, statistics, null,
                bloomOffset, bloomLength);
    }

    /**
     * The page indexes of the chunk last written, or null when {@link ParquetOptions#indexes} is off.
     *
     * @return the indexes
     */
    Indexes indexes() {
        return indexes;
    }

    /**
     * Compresses {@code page} and writes its header and bytes.
     */
    private void write(final Page page) {
        uncompressed += page.data().length;
        final var stored = codec.compress(page.data());
        // The CRC32 of the stored bytes, kept as a signed 32-bit value.
        final var crc = options.checksums() ? (Integer) (int) Checksums.crc32(stored) : null;
        final var header = new PageHeader(page.dictionary() ? PageType.DICTIONARY_PAGE : PageType.DATA_PAGE,
                page.data().length, stored.length, crc, page.dictionary() ? null : page.header(), null,
                page.dictionary() ? page.entries() : null);
        final var writer = new CompactWriter();
        header.write(writer);
        final var bytes = writer.bytes();
        // Page headers are not length-prefixed: the header, then the stored page.
        Malformed.unwrap(output.write(bytes));
        Malformed.unwrap(output.write(stored));
        compressed += bytes.length + stored.length;
    }
}
