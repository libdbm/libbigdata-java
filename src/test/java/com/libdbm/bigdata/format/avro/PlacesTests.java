package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.internal.Header;
import com.libdbm.bigdata.format.avro.internal.Sink;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A table read decodes each record's fields into the lists of their columns,
 * with every cap of the map path: a field left out by the projection is decoded
 * and dropped, so the decoder's depth and value budget still apply to it; the row and byte caps are checked per
 * chunk; the compressed-input cap applies.
 */
class PlacesTests {

    private static final ScanOptions ALL = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private static final ScanOptions KEY = ScanOptions.builder().maxRows(null).maxBytes(null)
            .projection(List.of("k")).build();

    /**
     * The records a table read decodes into columns before it checks its caps.
     */
    private static final int CHUNK = 4096;

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    private static final byte[] SYNC = new byte[16];

    private static final String LONGS = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"a\","
            + "\"type\":\"long\"},{\"name\":\"s\",\"type\":\"string\"}]}";

    private static final String LINKED = """
            {"type":"record","name":"r","fields":[
              {"name":"k","type":"long"},
              {"name":"n","type":["null",{"type":"record","name":"Node","fields":[
                {"name":"next","type":["null","Node"]}]}]}
            ]}""";

    private static Location at(final String file) {
        return ok(Location.parse("mem://places/" + file));
    }

    // A file of one block holding the encoded records, under the null codec.
    private static Location file(final Storage storage, final String name, final String schema,
            final int count, final byte[] data) {
        final var sink = new Sink();
        Header.write(sink, schema, "null", SYNC);
        sink.writeLong(count);
        sink.writeLong(data.length);
        sink.writeFixed(data);
        sink.writeFixed(SYNC);
        final var location = at(name);
        ok(storage.publish(location, sink.bytes()));
        return location;
    }

    // One record of LINKED: k, then a chain of levels nodes in n.
    private static byte[] chain(final int levels) {
        final var data = new byte[2 + levels];
        data[0] = 0x0E;
        Arrays.fill(data, 1, 1 + levels, (byte) 0x02);
        return data;
    }

    private static List<Result<Table, ErrorDetails>> drain(final Stream<Result<Table, ErrorDetails>> stream) {
        try (stream) {
            return stream.toList();
        }
    }

    // The outcome of a read: its rows, or its failure's kind and message.
    private static String outcome(final Result<?, ErrorDetails> result) {
        if (!result.ok()) {
            return result.error().kind() + ": " + result.error().message();
        }
        return result.value() instanceof Table table ? "rows " + table.size() : "rows " + ((List<?>) result.value())
                .size();
    }

    private static List<Map<String, Object>> rows(final int count) {
        final var out = new ArrayList<Map<String, Object>>();
        for (var index = 0; index < count; index++) {
            out.add(Map.of("a", (long) index, "s", "row-" + index));
        }
        return out;
    }

    private static Location publish(final Storage storage, final String name, final AvroOptions options,
            final List<Map<String, Object>> records) {
        final var location = at(name);
        ok(new AvroWriter(options).write(storage, location, LONGS, records));
        return location;
    }

    @Test
    void testAFieldLeftOutIsDecodedUnderTheDepthCap() {
        final var storage = new MemoryStorage();
        final var outcomes = new ArrayList<String>();
        for (var levels = 25; levels <= 40; levels++) {
            final var location = file(storage, "linked" + levels + ".avro", LINKED, 1, chain(levels));
            final var records = outcome(READER.read(storage, location));
            outcomes.add(records);
            assertEquals(records, outcome(READER.read(storage, location, KEY)), "levels " + levels);
            assertEquals(records, outcome(drain(READER.batches(storage, location, 1, KEY)).getFirst()),
                    "levels " + levels);
        }
        assertTrue(outcomes.contains("rows 1"), outcomes.toString());
        assertTrue(outcomes.contains("corrupt: Avro decoding nesting exceeds depth 100"), outcomes.toString());
    }

    @Test
    void testAShallowFieldLeftOutReadsItsKeptColumn() {
        final var storage = new MemoryStorage();
        final var location = file(storage, "linked.avro", LINKED, 1, chain(3));
        final var table = ok(READER.read(storage, location, KEY));
        assertEquals(List.of("k"), table.schema().names());
        assertEquals(7L, table.column(0).value(0));
    }

    @Test
    @Timeout(60)
    void testTheValueBudgetIsABlocksSoALargeFileOfSmallBlocksReads() {
        // Each block has the 10M budget, so two records of 6M items in blocks of one record read, where a
        // file-wide budget would refuse the second; a field left out is still charged.
        final var storage = new MemoryStorage();
        final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"a\",\"type\":{\"type\":"
                + "\"array\",\"items\":\"null\"}},{\"name\":\"k\",\"type\":\"long\"}]}";
        final var nulls = Collections.nCopies(6_000_000, null);
        final var location = at("budget.avro");
        ok(new AvroWriter(AvroOptions.builder().rows(1).build()).write(storage, location, schema,
                List.of(Map.of("a", nulls, "k", 1L), Map.of("a", nulls, "k", 2L))));
        assertEquals(List.of(1L, 2L), ok(READER.read(storage, location, KEY)).column(0).values());
        final var batches = drain(READER.batches(storage, location, 1, KEY));
        assertEquals(2, batches.size());
        assertEquals(2L, ok(batches.getLast()).column(0).value(0));
    }

    @Test
    void testTheCompressedCapAppliesToATableRead() {
        final var storage = new MemoryStorage();
        final var location = publish(storage, "rows.avro", AvroOptions.defaults(), rows(100));
        final var reader = new AvroReader(AvroOptions.builder().compressed(10L).build());
        final var expected = failsWith(reader.read(storage, location), Kind.LIMIT);
        assertEquals(expected, failsWith(reader.read(storage, location, ALL), Kind.LIMIT));
        assertEquals(expected, failsWith(drain(reader.batches(storage, location, 10, ALL)).getLast(), Kind.LIMIT));
        assertEquals(100, ok(new AvroReader(AvroOptions.builder().compressed(null).build())
                .read(storage, location, ALL)).size());
    }

    @Test
    void testTheRowCapIsCheckedAtEachChunk() {
        final var storage = new MemoryStorage();
        final var location = publish(storage, "rows.avro", AvroOptions.defaults(), rows(CHUNK * 2 + 1));
        failsWith(READER.read(storage, location, ScanOptions.builder().maxRows((long) CHUNK - 1).build()),
                Kind.LIMIT, "Avro result exceeds maxRows=" + (CHUNK - 1));
        failsWith(READER.read(storage, location, ScanOptions.builder().maxRows((long) CHUNK * 2).build()),
                Kind.LIMIT, "Avro result exceeds maxRows=" + CHUNK * 2);
        final var table = ok(READER.read(storage, location, ScanOptions.builder().maxRows((long) CHUNK * 2 + 1)
                .build()));
        assertEquals(CHUNK * 2 + 1, table.size());
        assertEquals("row-" + CHUNK * 2, table.column(1).value(CHUNK * 2));
        assertEquals((long) CHUNK, table.column(0).value(CHUNK));
    }

    @Test
    void testTheByteCapIsCheckedAtEachChunk() {
        final var storage = new MemoryStorage();
        final var location = publish(storage, "rows.avro", AvroOptions.defaults(), rows(CHUNK * 2));
        final var first = ok(READER.read(storage, publish(storage, "first.avro", AvroOptions.defaults(),
                rows(CHUNK)), ALL)).memory();
        failsWith(READER.read(storage, location, ScanOptions.builder().maxBytes(first - 1).build()), Kind.LIMIT,
                "Avro result exceeds maxBytes=" + (first - 1));
        failsWith(READER.read(storage, location, ScanOptions.builder().maxBytes(first).build()), Kind.LIMIT,
                "Avro result exceeds maxBytes=" + first);
    }

    @Test
    void testARecordPastAFullChunkIsReadBeforeTheCapsAreChecked() {
        // The record after a full chunk is decoded before the chunk's caps are checked, so a corrupt record there
        // fails as CORRUPT, not LIMIT.
        final var storage = new MemoryStorage();
        final var bytes = ok(new AvroWriter(AvroOptions.builder().rows(CHUNK).build()).bytes(LONGS,
                rows(CHUNK + 1)));
        final var whole = at("whole.avro");
        ok(storage.publish(whole, bytes));
        final var truncated = at("truncated.avro");
        ok(storage.publish(truncated, Arrays.copyOf(bytes, bytes.length - 20)));
        final var capped = ScanOptions.builder().maxRows((long) CHUNK - 1).build();
        failsWith(READER.read(storage, truncated, capped), Kind.CORRUPT, "Truncated Avro block");
        failsWith(READER.read(storage, whole, capped), Kind.LIMIT, "Avro result exceeds maxRows=" + (CHUNK - 1));
    }
}
