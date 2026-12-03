package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.format.arrow.internal.Builder;
import com.libdbm.bigdata.format.arrow.internal.Frames;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The IPC stream format, read and written, the format found by its magic in every entry point: the writer's stream,
 * the reader's entry points over streams, compressed and not, empty streams, and each check of the stream read.
 * Every test has a timeout, since a read loops over the stream's messages.
 */
@Timeout(60)
class StreamTests {

    private static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    private static final Location AT = Location.parse("mem://test/s.arrows").value();

    private static final ScanOptions NONE = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private static final byte[] END = {-1, -1, -1, -1, 0, 0, 0, 0};

    // The table of int64 ids and their names, every third name null.
    private static Table table(final long count) {
        final var names = LongStream.range(0, count).mapToObj(i -> i % 3 == 0 ? null : "n" + i)
                .map(Object.class::cast).toList();
        return ok(Table.of("t", List.of(ok(IntegerColumn.of("id", DataType.INT64,
                LongStream.range(0, count).boxed().toList(), false)),
                ok(ListColumn.of("name", DataType.STRING, names, true))),
                new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING, true)))));
    }

    private static ArrowWriter writer(final int rows, final ArrowCompression compression) {
        return new ArrowWriter(ArrowOptions.builder().stream(true).rows(rows).compression(compression).build());
    }

    private static MemoryStorage stored(final byte[] bytes) {
        final var storage = new MemoryStorage();
        ok(storage.publish(AT, bytes));
        return storage;
    }

    private static List<Result<Table, ErrorDetails>> drain(final Stream<Result<Table, ErrorDetails>> stream) {
        try (stream) {
            return stream.toList();
        }
    }

    private static List<Object> values(final Table table, final String name) {
        return table.column(name).value().orElseThrow().values();
    }

    // A message of type with an empty header table, as the writer frames it, declaring a body of body bytes.
    private static byte[] message(final int type, final long body) {
        final var builder = new Builder();
        builder.start(0);
        final var header = builder.end();
        builder.start(5);
        builder.i16(0, Messages.V5, 0);
        builder.u8(1, type, 0);
        builder.offset(2, header);
        builder.i64(3, body, 0);
        final var out = new ByteArrayOutputStream();
        Frames.message(out, builder.finish(builder.end()), new byte[(int) Math.max(0, body)]);
        return out.toByteArray();
    }

    private static byte[] schema() {
        final var out = new ByteArrayOutputStream();
        Frames.message(out, Messages.schema(table(0).schema().fields()), new byte[0]);
        return out.toByteArray();
    }

    private static byte[] join(final byte[]... parts) {
        final var out = new ByteArrayOutputStream();
        for (final var part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }

    private static byte[] read(final MemoryStorage storage) {
        try (var input = ok(storage.open(AT))) {
            return ok(input.read(0, (int) input.length()));
        }
    }

    @Test
    void testTheWriterWritesTheStreamFormat() {
        final var table = table(5);
        final var bytes = ok(writer(2, ArrowCompression.NONE).bytes(table));
        // No ARROW1 magic; the Schema message first; ends with the end-of-stream marker.
        assertEquals(-1, ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(0));
        assertArrayEquals(END, Arrays.copyOfRange(bytes, bytes.length - 8, bytes.length));
        // A write through storage, and a Sink of the same batches, give the same bytes.
        final var storage = new MemoryStorage();
        ok(writer(2, ArrowCompression.NONE).write(storage, AT, table));
        assertArrayEquals(bytes, read(storage));
        final var other = new MemoryStorage();
        final var sink = ok(writer(2, ArrowCompression.NONE).open(other, AT, table.schema()));
        ok(sink.write(table.slice(0, 2)));
        ok(sink.write(table.slice(2, 4)));
        ok(sink.write(table.slice(4, 5)));
        ok(sink.close());
        assertArrayEquals(bytes, read(other));
    }

    @ParameterizedTest
    @EnumSource(ArrowCompression.class)
    void testEachEntryPointReadsAStream(final ArrowCompression compression) {
        final var table = table(1000);
        final var bytes = ok(writer(300, compression).bytes(table));
        final var storage = stored(bytes);
        assertEquals(table.schema().names(), ok(READER.schema(storage, AT, ScanOptions.defaults())).names());
        for (final var back : List.of(ok(READER.read(storage, AT, ScanOptions.defaults())), ok(READER.read(bytes)))) {
            assertEquals("arrow_table", back.name());
            assertEquals(values(table, "id"), values(back, "id"));
            assertEquals(values(table, "name"), values(back, "name"));
        }
        final var batches = drain(READER.batches(storage, AT, 200, ScanOptions.defaults()));
        assertEquals(List.of(200, 100, 200, 100, 200, 100, 100), batches.stream().map(batch -> ok(batch).size())
                .toList());
        final var ids = new ArrayList<Object>();
        batches.forEach(batch -> ids.addAll(values(ok(batch), "id")));
        assertEquals(values(table, "id"), ids);
        assertEquals("arrow_batch", ok(batches.getFirst()).name());
    }

    /**
     * A stream gives its batches before a cut-off tail fails.
     */
    @Test
    void testAStreamGivesItsBatchesBeforeACutOffTailFails() {
        final var bytes = ok(writer(100, ArrowCompression.NONE).bytes(table(300)));
        // Cut the stream inside its third record batch.
        final var storage = stored(Arrays.copyOf(bytes, bytes.length - 40));
        final var batches = drain(READER.batches(storage, AT, 100, ScanOptions.defaults()));
        assertEquals(3, batches.size());
        assertEquals(List.of(100, 100), batches.subList(0, 2).stream().map(batch -> ok(batch).size()).toList());
        failsWith(batches.getLast(), Kind.CORRUPT);
    }

    @Test
    void testAnEmptyStreamKeepsItsSchema() {
        final var storage = new MemoryStorage();
        ok(writer(10, ArrowCompression.NONE).write(storage, AT, table(0)));
        final var bytes = read(storage);
        // The Schema message and the end marker alone.
        assertArrayEquals(join(schema(), END), bytes);
        final var back = ok(READER.read(storage, AT, ScanOptions.defaults()));
        assertEquals(0, back.size());
        assertEquals(List.of("id", "name"), back.schema().names());
        assertEquals(List.of("id", "name"), ok(READER.read(bytes)).schema().names());
        assertTrue(drain(READER.batches(storage, AT, 10, ScanOptions.defaults())).isEmpty());
        // bytes writes one empty batch, as for a file.
        assertEquals(0, ok(READER.read(ok(writer(10, ArrowCompression.NONE).bytes(table(0))))).size());
    }

    @Test
    void testASinkWithNoBatchWritesASchemaOnlyStream() {
        final var storage = new MemoryStorage();
        final var sink = ok(writer(10, ArrowCompression.NONE).open(storage, AT, table(0).schema()));
        ok(sink.close());
        // The Schema message and the end marker alone, as the write of an empty table.
        assertArrayEquals(join(schema(), END), read(storage));
    }

    @Test
    void testTheProjectionAndFilterApplyToAStream() {
        final var storage = stored(ok(writer(4, ArrowCompression.ZSTD).bytes(table(10))));
        final var projected = ScanOptions.builder().projection(List.of("name")).build();
        assertEquals(List.of("name"), ok(READER.schema(storage, AT, projected)).names());
        final var back = ok(READER.read(storage, AT, projected));
        assertEquals(List.of("name"), back.schema().names());
        assertEquals(values(table(10), "name"), values(back, "name"));
        assertEquals(List.of("name"), ok(drain(READER.batches(storage, AT, 100, projected)).getFirst()).schema()
                .names());
        final var unknown = ScanOptions.builder().projection(List.of("id", "nope")).build();
        failsWith(READER.schema(storage, AT, unknown), Kind.INVALID, "Unknown column(s) in projection: nope");
        failsWith(READER.read(storage, AT, unknown), Kind.INVALID, "Unknown column(s) in projection: nope");
        failsWith(drain(READER.batches(storage, AT, 10, unknown)).getFirst(), Kind.INVALID);
        final var filter = ScanOptions.builder().filter(RowFilter.compare("nope", FilterOp.EQ, 1L)).build();
        failsWith(READER.read(storage, AT, filter), Kind.INVALID, "Unknown column(s) in filter: nope");
        failsWith(drain(READER.batches(storage, AT, 10, filter)).getFirst(), Kind.INVALID);
    }

    @Test
    void testAStreamOverTheCapsIsALimit() {
        final var bytes = ok(writer(2, ArrowCompression.NONE).bytes(table(5)));
        final var storage = stored(bytes);
        failsWith(READER.read(storage, AT, ScanOptions.builder().maxRows(3L).build()), Kind.LIMIT, "Arrow stream");
        // A record batch over maxBytes, before it is read.
        final var small = ScanOptions.builder().maxRows(null).maxBytes(64L).build();
        failsWith(READER.read(storage, AT, small), Kind.LIMIT,
                "exceeds maxBytes=64; pass ScanOptions.builder().maxBytes(null)");
        failsWith(drain(READER.batches(storage, AT, 10, small)).getFirst(), Kind.LIMIT, "exceeds maxBytes=64");
        assertEquals(5, ok(READER.read(storage, AT, NONE)).size());
    }

    @Test
    void testAStreamWithNoSchemaIsCorrupt() {
        for (final var bytes : List.of(new byte[0], END, new byte[7])) {
            failsWith(READER.read(bytes), Kind.CORRUPT, "Arrow IPC stream has no Schema message");
            failsWith(READER.schema(stored(bytes), AT, ScanOptions.defaults()), Kind.CORRUPT,
                    "Arrow IPC stream has no Schema message");
        }
    }

    @Test
    void testAStreamNotBeginningWithASchemaIsCorrupt() {
        final var bytes = join(message(Messages.RECORD, 0), END);
        failsWith(READER.read(bytes), Kind.CORRUPT, "An Arrow IPC stream must begin with a Schema message");
        failsWith(READER.schema(stored(bytes), AT, ScanOptions.defaults()), Kind.CORRUPT,
                "An Arrow IPC stream must begin with a Schema message");
    }

    @Test
    void testThePreOneFramingIsCorrupt() {
        // Before Arrow 0.15 a message was its length and its FlatBuffer, with no continuation marker.
        final var framed = schema();
        final var old = Arrays.copyOfRange(framed, 4, framed.length);
        failsWith(READER.read(old), Kind.CORRUPT, "Arrow IPC stream message at byte 0 has no continuation marker");
        failsWith(READER.read(join(schema(), new byte[8])), Kind.CORRUPT,
                "Arrow IPC stream message at byte " + framed.length + " has no continuation marker");
    }

    @Test
    void testAMessageLengthOutsideItsBoundsIsCorrupt() {
        for (final var size : new int[]{-8, (int) Limits.FOOTER + 8}) {
            final var head = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putInt(-1).putInt(size).array();
            failsWith(READER.read(head), Kind.CORRUPT, "Invalid Arrow message length: " + size);
        }
        // A message running past the end of the stream.
        final var framed = schema();
        failsWith(READER.read(Arrays.copyOf(framed, framed.length - 8)), Kind.CORRUPT, "Corrupt Arrow stream message");
    }

    @Test
    void testANegativeBodyLengthIsCorrupt() {
        failsWith(READER.read(join(schema(), message(Messages.RECORD, -8))), Kind.CORRUPT,
                "Invalid Arrow body length: -8");
    }

    @Test
    void testARecordBatchPastTheStreamIsCorrupt() {
        final var bytes = ok(writer(10, ArrowCompression.NONE).bytes(table(5)));
        final var cut = Arrays.copyOf(bytes, bytes.length - 16);
        failsWith(READER.read(cut), Kind.CORRUPT, "Corrupt Arrow stream record batch");
        failsWith(READER.read(stored(cut), AT, NONE), Kind.CORRUPT, "Corrupt Arrow stream record batch");
    }

    @Test
    void testADictionaryBatchNamingNoFieldIsCorrupt() {
        final var bytes = join(schema(), message(Messages.DICTIONARY, 0), END);
        failsWith(READER.read(bytes), Kind.CORRUPT, "Arrow dictionary batch 0 names no field");
        failsWith(READER.read(stored(bytes), AT, NONE), Kind.CORRUPT, "Arrow dictionary batch 0 names no field");
    }

    @Test
    void testAnUnexpectedMessageIsCorrupt() {
        final var head = schema();
        failsWith(READER.read(join(head, head, END)), Kind.CORRUPT,
                "Unexpected Arrow message type 1 at byte " + head.length);
    }

    @Test
    void testAStreamEndsAtItsMarkerOrTheEndOfTheFile() {
        final var bytes = ok(writer(2, ArrowCompression.NONE).bytes(table(5)));
        final var open = Arrays.copyOf(bytes, bytes.length - 8);
        // With no end marker, and with fewer than 8 trailing bytes, the stream ends at the end of the file.
        assertEquals(5, ok(READER.read(open)).size());
        assertEquals(5, ok(READER.read(join(open, new byte[5]))).size());
        assertEquals(5, ok(READER.read(stored(join(open, new byte[7])), AT, NONE)).size());
        // Anything after the end marker is not read.
        assertEquals(5, ok(READER.read(join(bytes, new byte[64]))).size());
    }

    @Test
    void testTheSchemaReadsOnlyTheFirstMessage() {
        // A stream whose batches are garbage still has its schema.
        final var bytes = join(schema(), new byte[64]);
        assertEquals(List.of("id", "name"), ok(READER.schema(stored(bytes), AT, ScanOptions.defaults())).names());
        failsWith(READER.read(bytes), Kind.CORRUPT);
    }

    @Test
    void testAFileIsStillFoundByItsMagic() {
        final var table = table(5);
        final var file = ok(new ArrowWriter(ArrowOptions.builder().rows(2).build()).bytes(table));
        assertFalse(Arrays.equals(file, ok(writer(2, ArrowCompression.NONE).bytes(table))));
        assertEquals(values(table, "id"), values(ok(READER.read(file)), "id"));
        assertEquals(values(table, "id"), values(ok(READER.read(stored(file), AT, NONE)), "id"));
        // A file whose leading magic is damaged is read through its footer, as pyarrow reads it, and not as a
        // stream.
        final var broken = file.clone();
        broken[0] = 'X';
        assertEquals(values(table, "id"), values(ok(READER.read(broken)), "id"));
        assertEquals(values(table, "id"), values(ok(READER.read(stored(broken), AT, NONE)), "id"));
        assertEquals(List.of("id", "name"), ok(READER.schema(stored(broken), AT, ScanOptions.defaults())).names());
        // A stream (no footer) whose first byte is damaged still fails as a stream.
        final var stream = ok(writer(2, ArrowCompression.NONE).bytes(table));
        stream[0] = 'X';
        failsWith(READER.read(stream), Kind.CORRUPT, "Arrow IPC stream message at byte 0 has no continuation marker");
        failsWith(READER.read(stored(stream), AT, NONE), Kind.CORRUPT,
                "Arrow IPC stream message at byte 0 has no continuation marker");
        // A stream that happens to end with the magic (six trailing bytes, which a stream read ignores) begins with
        // a continuation marker, so it is still a stream.
        final var valid = ok(writer(2, ArrowCompression.NONE).bytes(table));
        final var ended = Arrays.copyOf(valid, valid.length + 6);
        System.arraycopy("ARROW1".getBytes(StandardCharsets.US_ASCII), 0, ended, valid.length, 6);
        assertEquals(values(table, "id"), values(ok(READER.read(ended)), "id"));
        assertEquals(values(table, "id"), values(ok(READER.read(stored(ended), AT, NONE)), "id"));
    }

    @Test
    void testStreamColumnsAreNullableWhenTheyHoldNulls() {
        final var column = ok(ListColumn.of("a", DataType.INT64, Arrays.asList(1L, null), true));
        final var table = ok(Table.of("t", List.of(column),
                new Schema(List.of(Field.of("a", DataType.INT64, true)))));
        final var back = ok(READER.read(ok(writer(10, ArrowCompression.LZ4).bytes(table))));
        assertTrue(back.schema().fields().getFirst().nullable());
        assertEquals(Arrays.asList(1L, null), values(back, "a"));
    }
}
