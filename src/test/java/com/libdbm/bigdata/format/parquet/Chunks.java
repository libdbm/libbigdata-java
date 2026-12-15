package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.encoding.RLE;
import com.libdbm.bigdata.format.parquet.internal.reader.Columns;
import com.libdbm.bigdata.format.parquet.internal.schema.Levels;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.format.parquet.internal.thrift.DataPageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.Struct;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;

import java.io.ByteArrayOutputStream;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Reading the columns of a fixture through {@link ParquetReader}, and a hand-written chunk through {@link Columns};
 * and writing pages by hand.
 */
final class Chunks {

    private static final Location CHUNK = Location.parse("mem://test/chunk.parquet").value();

    private Chunks() {
    }

    /**
     * The directory of the copied fixtures.
     */
    static Path root() {
        try {
            return Path.of(Objects.requireNonNull(Chunks.class.getResource("footers.tsv")).toURI()).getParent();
        } catch (final URISyntaxException error) {
            throw new IllegalStateException(error);
        }
    }

    /**
     * The location of the fixture {@code name}, under the fixtures.
     */
    static Location fixture(final String name) {
        return Location.file(root().resolve(name).toString());
    }

    /**
     * Every column of the flat fixture {@code name}, read through {@link ParquetReader#read}, by name.
     */
    static Result<Map<String, Column>, ErrorDetails> columns(final String name, final ParquetOptions options) {
        final var read = new ParquetReader(options).read(new LocalStorage(), fixture(name), ScanOptions.defaults());
        return read.map(table -> {
            final var out = new LinkedHashMap<String, Column>();
            table.columns().forEach(column -> out.put(column.name(), column));
            return out;
        });
    }

    /**
     * The values of the fixture's first column, read with the default options: the tests' {@code read}.
     */
    static Result<List<Object>, ErrorDetails> first(final String name) {
        return columns(name, ParquetOptions.defaults()).map(map -> map.values().iterator().next().values());
    }

    /**
     * The flat column {@code element} describes, from a chunk of one uncompressed PLAIN V1 page of {@code count}
     * values whose metadata declares {@code declared}: every value present, with definition levels when the element
     * is optional.
     */
    static Result<Column, ErrorDetails> read(final SchemaElement element, final byte[] values, final int count,
            final long declared, final ParquetOptions options) {
        return read(element, values, count, declared, options, Encoding.PLAIN);
    }

    /**
     * As {@link #read(SchemaElement, byte[], int, long, ParquetOptions)}, the page's values in {@code encoding}.
     */
    static Result<Column, ErrorDetails> read(final SchemaElement element, final byte[] values, final int count,
            final long declared, final ParquetOptions options, final Encoding encoding) {
        final var nullable = element.repetition() == Repetition.OPTIONAL;
        final var present = new int[count];
        Arrays.fill(present, 1);
        final var levels = nullable ? RLE.encode(present, 1) : new byte[0];
        final var payload = nullable ? concat(int32s(levels.length), levels, values) : values;
        final var page = concat(serialize(new PageHeader(PageType.DATA_PAGE, payload.length, payload.length, null,
                new DataPageHeader(count, encoding, Encoding.RLE, Encoding.RLE, null), null, null)), payload);
        final var metadata = new ColumnMetaData(element.type(), List.of(encoding), List.of(element.name()),
                CompressionCodec.UNCOMPRESSED, declared, page.length, page.length, null, 0, null, null, null, null,
                null, null);
        final var storage = new MemoryStorage();
        storage.publish(CHUNK, page).value();
        try (var input = storage.open(CHUNK).value()) {
            return Malformed.capture(() -> Columns.read(input, metadata, element, new Levels(nullable ? 1 : 0, 0),
                    element.name(), options));
        }
    }

    /**
     * {@code struct} in the compact protocol.
     */
    static byte[] serialize(final Struct struct) {
        final var writer = new CompactWriter();
        struct.write(writer);
        return writer.bytes();
    }

    /**
     * {@code parts} end to end.
     */
    static byte[] concat(final byte[]... parts) {
        final var out = new ByteArrayOutputStream();
        for (final var part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }

    /**
     * {@code values} as little-endian int32s.
     */
    static byte[] int32s(final int... values) {
        final var buffer = ByteBuffer.allocate(values.length * 4).order(ByteOrder.LITTLE_ENDIAN);
        for (final var value : values) {
            buffer.putInt(value);
        }
        return buffer.array();
    }

    /**
     * {@code values} as little-endian int64s.
     */
    static byte[] int64s(final long... values) {
        final var buffer = ByteBuffer.allocate(values.length * 8).order(ByteOrder.LITTLE_ENDIAN);
        for (final var value : values) {
            buffer.putLong(value);
        }
        return buffer.array();
    }

    /**
     * {@code values} as little-endian doubles.
     */
    static byte[] doubles(final double... values) {
        final var buffer = ByteBuffer.allocate(values.length * 8).order(ByteOrder.LITTLE_ENDIAN);
        for (final var value : values) {
            buffer.putDouble(value);
        }
        return buffer.array();
    }
}
