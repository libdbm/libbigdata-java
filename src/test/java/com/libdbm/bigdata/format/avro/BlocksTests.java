package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.internal.Sink;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * OCF blocks: a block's record count is checked against what it can hold, and a count of 0 is an empty block; and,
 * in {@link Writer}, the writer closes a block at 10,000 records or 1 MiB of encoded records. The crafted hostile
 * files are read in {@link HostileTests}.
 */
class BlocksTests {

    private static final byte[] SYNC = new byte[16];
    private static final String LONGS = "[{\"name\":\"a\",\"type\":\"long\"}]";

    static {
        for (var i = 0; i < 16; i++) {
            SYNC[i] = (byte) (i + 1);
        }
    }

    /**
     * An OCF file of records of {@code fields}, its blocks each a count and its encoded records.
     */
    static byte[] file(final String fields, final List<Map.Entry<Long, byte[]>> blocks) {
        final var sink = new Sink();
        sink.writeFixed(new byte[]{'O', 'b', 'j', 1});
        sink.writeLong(2);
        sink.writeString("avro.schema");
        sink.writeBytes(("{\"type\":\"record\",\"name\":\"r\",\"fields\":" + fields + "}")
                .getBytes(StandardCharsets.UTF_8));
        sink.writeString("avro.codec");
        sink.writeBytes("null".getBytes(StandardCharsets.UTF_8));
        sink.writeLong(0);
        sink.writeFixed(SYNC);
        for (final var block : blocks) {
            sink.writeLong(block.getKey());
            sink.writeBytes(block.getValue());
            sink.writeFixed(SYNC);
        }
        return sink.bytes();
    }

    private static byte[] longs(final long... values) {
        final var sink = new Sink();
        for (final var value : values) {
            sink.writeLong(value);
        }
        return sink.bytes();
    }

    private static Result<Table, ErrorDetails> read(final String fields, final List<Map.Entry<Long, byte[]>> blocks) {
        final var storage = new MemoryStorage();
        final var location = Location.parse("mem://test/t.avro").value();
        ok(storage.publish(location, file(fields, blocks)));
        return new AvroReader(AvroOptions.defaults()).read(storage, location, ScanOptions.defaults());
    }

    @Test
    void testABlockOfNoRecordsIsEmpty() {
        final var table = ok(read(LONGS, List.of(Map.entry(0L, new byte[0]), Map.entry(2L, longs(1, 2)),
                Map.entry(0L, new byte[0]))));
        assertEquals(List.of(1L, 2L), table.column("a").value().orElseThrow().values());
    }

    @Test
    void testANegativeCountIsCorrupt() {
        failsWith(read(LONGS, List.of(Map.entry(-1L, new byte[0]))), Kind.CORRUPT, "negative count");
    }

    @Test
    void testACountPastWhatTheBlockHoldsIsCorrupt() {
        // A long takes at least a byte, so 2 bytes hold at most 2.
        failsWith(read(LONGS, List.of(Map.entry(3L, longs(1, 2)))), Kind.CORRUPT, "declares 3 records in 2 bytes");
    }

    @Test
    void testRecordsThatTakeNoBytesAreHeldToTheRowCap() {
        final var nulls = "[{\"name\":\"n\",\"type\":\"null\"}]";
        assertEquals(3, ok(read(nulls, List.of(Map.entry(3L, new byte[0])))).size());
        failsWith(read(nulls, List.of(Map.entry(1L << 40, new byte[0]))), Kind.LIMIT, "take no bytes");
    }

    /**
     * The in-memory read of a file's bytes checks its counts as the storage read does.
     */
    @Test
    void testTheInMemoryReadChecksCountsAsTheStorageReadDoes() {
        final var reader = new AvroReader(AvroOptions.defaults());
        assertEquals(List.of(Map.of("a", 1L), Map.of("a", 2L)), ok(reader.read(file(LONGS,
                List.of(Map.entry(0L, new byte[0]), Map.entry(2L, longs(1, 2)))))));
        failsWith(reader.read(file(LONGS, List.of(Map.entry(-1L, new byte[0])))), Kind.CORRUPT,
                "Avro OCF block has a negative count: -1");
        failsWith(reader.read(file(LONGS, List.of(Map.entry(3L, longs(1, 2))))), Kind.CORRUPT,
                "Avro OCF block declares 3 records in 2 bytes");
        failsWith(reader.read(file("[{\"name\":\"n\",\"type\":\"null\"}]", List.of(Map.entry(1L << 40,
                new byte[0])))), Kind.LIMIT, "Avro OCF block declares 1099511627776 records that take no bytes, over "
                        + "the 10000000-row cap");
    }

    @Nested
    class Writer {

        private static final String SCHEMA = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"id\","
                + "\"type\":\"long\"},{\"name\":\"s\",\"type\":\"string\"}]}";

        private static List<Map<String, Object>> records(final int count, final String text) {
            final var out = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < count; i++) {
                out.add(Map.of("id", (long) i, "s", text == null ? "n" + i : text));
            }
            return out;
        }

        @ParameterizedTest
        @EnumSource(value = AvroCodec.class, names = {"NULL", "DEFLATE", "SNAPPY"})
        void testRecordsGoInBoundedBlocksAndReadBack(final AvroCodec codec) {
            final var count = 10_000 * 2 + 5;
            final var bytes = ok(new AvroWriter(AvroOptions.builder().codec(codec).build()).bytes(SCHEMA,
                    records(count, null)));
            // Three blocks.
            assertEquals(List.of(10_000L, 10_000L, 5L), SinkTests.blocks(bytes));
            final var read = ok(new AvroReader(AvroOptions.defaults()).read(bytes));
            assertEquals(count, read.size());
            assertEquals(Map.of("id", count - 1L, "s", "n" + (count - 1)), read.getLast());
        }

        @Test
        void testABlockClosesAtItsByteBound() {
            final var bytes = ok(new AvroWriter(AvroOptions.builder().codec(AvroCodec.NULL).build()).bytes(SCHEMA,
                    records(3000, "x".repeat(1000))));
            // About 3 MB of records: three or four blocks of at most 1 MiB.
            final var blocks = SinkTests.blocks(bytes);
            assertTrue(blocks.size() >= 3, blocks::toString);
            assertEquals(3000, ok(new AvroReader(AvroOptions.defaults()).read(bytes)).size());
        }
    }
}
