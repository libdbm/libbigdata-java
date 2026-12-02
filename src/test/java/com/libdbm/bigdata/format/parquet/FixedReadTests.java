package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FixedColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A flat {@code FIXED_LEN_BYTE_ARRAY} column that reads as BINARY reads as a {@link FixedColumn}, from PLAIN and
 * other pages (dictionary pages are read in {@code UUIDTests}, from a file pyarrow wrote), with the values the boxed
 * path gives: a {@link ParquetOptions#tolerate} read, which takes the boxed path, is the oracle.
 */
class FixedReadTests {

    private static final Location FILE = Location.parse("mem://test/fixed.parquet").value();

    private static final ParquetOptions TOLERANT = ParquetOptions.builder().tolerate(true).build();

    /**
     * {@code column}'s values with each array as a list, so they compare by content.
     */
    private static List<Object> contents(final Column column) {
        return column.values().stream().map(value -> {
            if (!(value instanceof byte[] bytes)) {
                return value;
            }
            final var out = new ArrayList<Byte>(bytes.length);
            for (final var b : bytes) {
                out.add(b);
            }
            return (Object) out;
        }).toList();
    }

    /**
     * Writes {@code values}, 4 bytes each or null, as a {@code fixed[4]} column, in row groups of 100 rows.
     */
    private static MemoryStorage written(final List<byte[]> values) {
        final var storage = new MemoryStorage();
        final var field = Field.of("f", DataType.BINARY, true).withMetadata(Map.of(ParquetWriter.FIXED, 4));
        final var column = ok(ListColumn.of("f", DataType.BINARY, new ArrayList<Object>(values), true));
        ok(new ParquetWriter(ParquetOptions.builder().rows(100).build()).write(storage, FILE,
                ok(Table.of("t", List.of(column), new Schema(List.of(field))))));
        return storage;
    }

    private static void same(final MemoryStorage storage, final List<byte[]> values) {
        final var read = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, FILE, ScanOptions.defaults()));
        final var oracle = ok(new ParquetReader(TOLERANT).read(storage, FILE, ScanOptions.defaults()));
        assertInstanceOf(FixedColumn.class, read.column(0));
        assertEquals(4, ((FixedColumn) read.column(0)).width());
        assertInstanceOf(ListColumn.class, oracle.column(0));
        assertEquals(contents(oracle.column(0)), contents(read.column(0)));
        assertEquals(values.size(), read.size());
    }

    private static byte[] value(final int i) {
        return new byte[]{(byte) (i >> 24), (byte) (i >> 16), (byte) (i >> 8), (byte) i};
    }

    @Test
    void testPlain() {
        final var values = new ArrayList<byte[]>();
        for (var i = 0; i < 1000; i++) {
            values.add(i % 7 == 3 ? null : value(i * 7919));
        }
        final var storage = written(values);
        same(storage, values);
    }

    @Test
    void testRequired() {
        final var storage = new MemoryStorage();
        final var field = Field.of("f", DataType.BINARY, false).withMetadata(Map.of(ParquetWriter.FIXED, 4));
        final var values = new ArrayList<Object>();
        for (var i = 0; i < 300; i++) {
            values.add(value(i));
        }
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, FILE, ok(Table.of("t",
                List.of(ok(ListColumn.of("f", DataType.BINARY, values, false))), new Schema(List.of(field))))));
        final var read = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, FILE, ScanOptions.defaults()));
        assertInstanceOf(FixedColumn.class, read.column(0));
        assertEquals(false, read.column(0).nullable());
        assertEquals(contents(ok(ListColumn.of("f", DataType.BINARY, values, false))), contents(read.column(0)));
    }

    @Test
    void testBatches() {
        final var values = new ArrayList<byte[]>();
        for (var i = 0; i < 1000; i++) {
            values.add(i % 11 == 0 ? null : value(i));
        }
        final var storage = written(values);
        final var oracle = ok(new ParquetReader(TOLERANT).read(storage, FILE, ScanOptions.defaults()));
        final var pieces = new ArrayList<Column>();
        try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(storage, FILE, 37,
                ScanOptions.defaults())) {
            batches.forEach(batch -> pieces.add(ok(batch).column(0)));
        }
        assertTrue(pieces.stream().allMatch(FixedColumn.class::isInstance));
        assertEquals(contents(oracle.column(0)), contents(ok(Column.concat(pieces))));
    }

    /**
     * parquet-testing's file of BYTE_STREAM_SPLIT columns, a {@code FIXED_LEN_BYTE_ARRAY(5)} among them, each with a
     * PLAIN twin: the split column takes the boxed decode and still reads as a {@link FixedColumn}.
     */
    @Test
    void testOtherEncoding() {
        final var location = Chunks.fixture("parquet-testing/data/byte_stream_split_extended.gzip.parquet");
        final var storage = new LocalStorage();
        final var table = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, location,
                ScanOptions.defaults()));
        final var oracle = ok(new ParquetReader(TOLERANT).read(storage, location, ScanOptions.defaults()));
        var found = 0;
        for (var i = 0; i < table.width(); i++) {
            final var column = table.column(i);
            if (column.type() != DataType.BINARY) {
                continue;
            }
            found++;
            assertInstanceOf(FixedColumn.class, column, column.name());
            assertEquals(contents(oracle.column(i)), contents(column), column.name());
        }
        assertTrue(found >= 2, "fixed-length columns found: " + found);
    }

    /**
     * parquet-testing's legacy file whose pages hold fewer values than they declare: still CORRUPT.
     */
    @Test
    void testShortPages() {
        final var location = Chunks.fixture("parquet-testing/data/fixed_length_byte_array.parquet");
        failsWith(new ParquetReader(ParquetOptions.defaults()).read(new LocalStorage(), location,
                ScanOptions.defaults()), Kind.CORRUPT);
    }
}
