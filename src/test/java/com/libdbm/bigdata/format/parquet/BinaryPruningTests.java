package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Row groups pruned by a {@code byte[]} literal, through statistics, page indexes and bloom filters, on a BINARY
 * column with a bloom filter ({@code key}) and one without ({@code bare}), a 16-byte fixed-length one with a bloom
 * filter ({@code fixed}) and a UUID one written from text ({@code text}) holding the
 * same values. Three row groups of 1,000 rows; row {@code i} holds the 16 big-endian bytes of {@code 2 * i}, so odd
 * values fall inside a group's bounds but hold no row.
 */
class BinaryPruningTests {

    private static final Location FILE = Location.parse("mem://test/binary.parquet").value();

    private MemoryStorage storage;

    /**
     * The 16 big-endian bytes of {@code value}.
     */
    private static byte[] key(final long value) {
        return ByteBuffer.allocate(16).putLong(8, value).array();
    }

    /**
     * {@code key(value)} as UUID text.
     */
    private static String text(final long value) {
        final var hex = HexFormat.of().formatHex(key(value));
        return hex.substring(0, 8) + "-" + hex.substring(8, 12) + "-" + hex.substring(12, 16) + "-"
                + hex.substring(16, 20) + "-" + hex.substring(20);
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 3000; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("key", key(2L * i));
            row.put("bare", key(2L * i));
            row.put("fixed", key(2L * i));
            row.put("text", text(2L * i));
            rows.add(row);
        }
        final var schema = new Schema(List.of(Field.of("key", DataType.BINARY), Field.of("bare", DataType.BINARY),
                Field.of("fixed", DataType.BINARY).withMetadata(Map.of(ParquetWriter.FIXED, 16)),
                Field.of("text", DataType.STRING).withMetadata(Map.of(ParquetWriter.UUID, true))));
        final var options = ParquetOptions.builder().rows(1000).blooms(Set.of("key", "fixed")).build();
        ok(new ParquetWriter(options).write(storage, FILE, ok(Table.rows("t", rows, schema))));
    }

    private List<Integer> kept(final RowFilter filter) {
        try (var file = ok(ParquetFile.open(storage, FILE, ParquetOptions.defaults()))) {
            return ok(file.groups(filter)).stream().map(ParquetFile.Group::index).toList();
        }
    }

    @Test
    void testEqualStatistics() {
        assertEquals(List.of(1), kept(RowFilter.compare("bare", FilterOp.EQ, key(3000))));
        assertEquals(List.of(), kept(RowFilter.compare("bare", FilterOp.EQ, key(9000))));
        // Inside group 1's bounds but held by no row: statistics alone keep it.
        assertEquals(List.of(1), kept(RowFilter.compare("bare", FilterOp.EQ, key(3001))));
    }

    @Test
    void testEqualBloom() {
        for (final var column : List.of("key", "fixed")) {
            assertEquals(List.of(), kept(RowFilter.compare(column, FilterOp.EQ, key(3001))), column);
        }
    }

    @Test
    void testOrderedLikeText() {
        for (final var operation : List.of(FilterOp.LT, FilterOp.LE, FilterOp.GT, FilterOp.GE)) {
            for (final var value : List.of(0L, 1998L, 2000L, 3001L, 5998L, 6000L)) {
                final var expected = kept(RowFilter.compare("text", operation, text(value)));
                // The text column reads as UUIDs: a UUID literal keeps what its text keeps.
                assertEquals(expected, kept(RowFilter.compare("text", operation, UUID.fromString(text(value)))),
                        operation + " " + value);
                assertEquals(expected, kept(RowFilter.compare("key", operation, key(value))), operation + " " + value);
                assertEquals(expected, kept(RowFilter.compare("fixed", operation, key(value))),
                        operation + " " + value);
            }
        }
    }

    @Test
    void testRead() {
        final var filter = RowFilter.compare("key", FilterOp.EQ, key(3000));
        final var read = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, FILE,
                ScanOptions.builder().filter(filter).build()));
        assertEquals(1000, read.size());
        assertEquals(1, read.rows().stream().filter(filter::matches).count());
    }
}
