package com.libdbm.bigdata.format.parquet.internal.writer;

import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.encoding.Encoder;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.DecimalType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.storage.Output;

import java.util.HashSet;
import java.util.List;

/**
 * Writes one flat column chunk. An optional column carries definition levels (1 for a
 * value, 0 for a null); a required one carries none, so a null in it is refused.
 */
final class Chunk {

    /**
     * The distinct values a probe counts before deciding a column is not dictionary material.
     */
    private static final int CAP = 4096;

    /**
     * The dictionary is one page, so its values share the page byte budget.
     */
    private static final int BUDGET = 1 << 20;

    private Chunk() {
    }

    /**
     * Writes {@code values} as the chunk of {@code element}. Throws
     * {@link Malformed} (INVALID) for a null in a required column. Its page indexes, or null, go to {@code sink}.
     */
    static ColumnChunk write(final Output output, final SchemaElement element, final List<Object> values,
            final ParquetOptions options, final List<Indexes> sink) {
        final var offset = output.position();
        final var encoding = choose(element.type(), values);
        final var optional = element.repetition() == Repetition.OPTIONAL;
        int[] definitions = null;
        if (optional) {
            definitions = new int[values.size()];
            for (var i = 0; i < definitions.length; i++) {
                definitions[i] = values.get(i) == null ? 0 : 1;
            }
        } else if (values.contains(null)) {
            throw Malformed.invalid("Column " + element.name() + " is required but holds a null");
        }
        final var pages = new Pages(output, options);
        final var metadata = pages.write(List.of(element.name()), element.type(), values, encoding, null, 0,
                definitions, optional ? 1 : 0, element.logical() instanceof DecimalType);
        sink.add(pages.indexes());
        return new ColumnChunk(null, offset, metadata, null, null, null, null, null);
    }

    /**
     * The encoding of {@code values}: dictionary when an integer or byte-array column has at most half as many
     * distinct values as values, else DELTA_BINARY_PACKED for integers and PLAIN for the rest. The probe stops counting
     * past {@link #CAP} distinct values or {@link #BUDGET} bytes of them.
     */
    static Encoding choose(final ParquetType type, final List<Object> values) {
        final var integer = type == ParquetType.INT32 || type == ParquetType.INT64;
        if (!integer && type != ParquetType.BYTE_ARRAY) {
            return Encoding.PLAIN;
        }
        final var unique = new HashSet<Object>();
        var size = 0L;
        var count = 0;
        var varied = false;
        for (final var value : values) {
            if (value == null) {
                continue;
            }
            count++;
            if (!varied && unique.add(value)) {
                size += Encoder.size(value);
                if (unique.size() > CAP || size > BUDGET) {
                    varied = true;
                }
            }
        }
        if (!varied && count > 0 && unique.size() <= count / 2) {
            return Encoding.RLE_DICTIONARY;
        }
        return integer ? Encoding.DELTA_BINARY_PACKED : Encoding.PLAIN;
    }
}
