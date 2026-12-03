package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.arrow.internal.Bodies;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import com.libdbm.bigdata.format.arrow.internal.Frames;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import com.libdbm.bigdata.format.arrow.internal.Messages.Batch;
import com.libdbm.bigdata.format.arrow.internal.Messages.Block;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.compress.lz4.LZ4Codec;
import com.libdbm.compress.zstd.ZSTDCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Body compression: the 'IPC' codec round trip, the raw {@code -1} path and the empty buffer on write, and each check
 * of the read from crafted bodies. Every test has a timeout, since a decode loops over its buffers.
 */
@Timeout(60)
class CompressionTests {

    private static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    private static final Location AT = Location.parse("mem://test/c.arrow").value();

    private static final List<Field> LONG = List.of(Field.of("a", DataType.INT64, true));

    @TempDir
    private Path directory;

    private static ArrowWriter writer(final ArrowCompression compression) {
        return new ArrowWriter(ArrowOptions.builder().compression(compression).build());
    }

    private static byte[] little(final long value) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
    }

    // A compressed buffer as Arrow stores it: the 8-byte length prefix, then the payload.
    private static byte[] prefixed(final long prefix, final byte[] payload) {
        final var out = new ByteArrayOutputStream();
        out.writeBytes(little(prefix));
        out.writeBytes(payload);
        return out.toByteArray();
    }

    // A file of one batch of the given nodes and buffers over body, compressed with code.
    private static byte[] crafted(final List<Field> fields, final long rows, final List<Node> nodes,
            final List<Slice> slices, final byte[] body, final int code) {
        final var out = new ByteArrayOutputStream();
        out.writeBytes(Frames.head());
        Frames.message(out, Messages.schema(fields), new byte[0]);
        final var offset = out.size();
        final var metadata = Frames.message(out, Messages.batch(rows, nodes, slices, body.length, code), body);
        out.writeBytes(Frames.tail(Messages.footer(fields, List.of(new Block(offset, metadata, body.length)))));
        return out.toByteArray();
    }

    // One row of column a, its value buffer the given bytes, with no validity buffer.
    private static byte[] single(final byte[] data, final int code) {
        return crafted(LONG, 1, List.of(new Node(1, 0)), List.of(new Slice(0, 0), new Slice(0, data.length)), data,
                code);
    }

    private static byte[] zstd(final byte[] raw) {
        return new ZSTDCodec().compress(raw);
    }

    private static byte[] lz4(final byte[] raw) {
        return new LZ4Codec().compress(raw);
    }

    private static First first(final byte[] bytes) {
        final var size = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(bytes.length - 10);
        final var block = Messages.footer(new Flat(bytes, bytes.length - 10 - size, size)).blocks().getFirst();
        final var start = (int) block.offset() + 8;
        final var length = block.metadata() - 8;
        final var flat = new Flat(bytes, start, length);
        return new First(Messages.batch(flat, Messages.message(flat).header()), start + length);
    }

    private static long prefix(final byte[] bytes, final First first, final Slice slice) {
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getLong(first.base() + (int) slice.offset());
    }

    @ParameterizedTest
    @EnumSource(value = ArrowCompression.class, names = {"LZ4", "ZSTD"})
    void testRoundTripsWithCodecBodyCompression(final ArrowCompression codec) {
        final var table = WriterTests.sample(1500);
        final var location = Location.file(directory.resolve("c_" + codec + ".arrow").toString());
        ok(new ArrowWriter(ArrowOptions.builder().rows(500).compression(codec).build()).write(new LocalStorage(),
                location, table));
        final var back = ok(READER.read(new LocalStorage(), location, ScanOptions.defaults()));
        assertEquals(1500, back.size());
        for (final var name : WriterTests.NAMES) {
            assertEquals(table.column(name).value().orElseThrow().values(),
                    back.column(name).value().orElseThrow().values(),
                    "column " + name + " (" + codec + ")");
        }
    }

    @ParameterizedTest
    @EnumSource(value = ArrowCompression.class, names = {"LZ4", "ZSTD"})
    void testTheBytesOfATableAreCompressed(final ArrowCompression codec) {
        final var table = WriterTests.sample(1000);
        final var bytes = ok(writer(codec).bytes(table));
        final var first = first(bytes);
        assertEquals(codec.code(), first.batch().codec());
        assertTrue(bytes.length < ok(writer(ArrowCompression.NONE).bytes(table)).length);
        final var back = ok(READER.read(bytes));
        for (final var name : WriterTests.NAMES) {
            assertEquals(table.column(name).value().orElseThrow().values(),
                    back.column(name).value().orElseThrow().values());
        }
    }

    @Test
    void testABufferCompressionDoesNotShrinkIsStoredRaw() {
        // Random bytes do not compress: the buffer is stored as it is, behind the prefix -1.
        final var random = new Random(7);
        final var values = new ArrayList<Object>();
        for (var i = 0; i < 64; i++) {
            values.add(random.nextLong());
        }
        final var table = ok(Table.of("t", List.of(ok(ListColumn.of("a", DataType.INT64, values, false))),
                new Schema(List.of(Field.of("a", DataType.INT64, false)))));
        for (final var codec : List.of(ArrowCompression.LZ4, ArrowCompression.ZSTD)) {
            final var bytes = ok(writer(codec).bytes(table));
            final var first = first(bytes);
            final var data = first.batch().slices().get(1);
            assertEquals(-1, prefix(bytes, first, data));
            assertEquals(8 + 64 * 8, data.length());
            assertEquals(values, ok(READER.read(bytes)).column("a").value().orElseThrow().values());
        }
    }

    @Test
    void testAnEmptyBufferHasNoPrefix() {
        // A column with no nulls has an empty validity buffer, written without a prefix.
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("a", DataType.INT64,
                Collections.nCopies(100, 3L), false))), new Schema(List.of(Field.of("a", DataType.INT64, false)))));
        final var bytes = ok(writer(ArrowCompression.ZSTD).bytes(table));
        final var first = first(bytes);
        assertEquals(new Slice(0, 0), first.batch().slices().getFirst());
        assertEquals(800, prefix(bytes, first, first.batch().slices().get(1)));
        // And an empty batch reads, every buffer empty.
        final var empty = crafted(LONG, 0, List.of(new Node(0, 0)), List.of(new Slice(0, 0), new Slice(0, 0)),
                new byte[0], 1);
        assertEquals(0, ok(READER.read(empty)).size());
    }

    @Test
    void testARawBufferReadsAsItIs() {
        final var table = ok(READER.read(single(prefixed(-1, little(42)), 0)));
        assertEquals(List.of(42L), table.column("a").value().orElseThrow().values());
    }

    @Test
    void testEachCodecReadsItsBuffers() {
        assertEquals(List.of(42L), ok(READER.read(single(prefixed(8, lz4(little(42))), 0))).column("a")
                .value().orElseThrow().values());
        assertEquals(List.of(42L), ok(READER.read(single(prefixed(8, zstd(little(42))), 1))).column("a")
                .value().orElseThrow().values());
    }

    @Test
    void testABufferShorterThanItsPrefixIsCorrupt() {
        // At the end of the body, the prefix's range is checked against the buffer; within the body, the buffer's
        // length is checked against its prefix.
        failsWith(READER.read(single(new byte[4], 1)), Kind.CORRUPT,
                "Corrupt Arrow compression prefix: bytes [0, 8) exceed the 4-byte buffer");
        failsWith(READER.read(crafted(LONG, 1, List.of(new Node(1, 0)), List.of(new Slice(0, 0), new Slice(0, 4)),
                new byte[16], 1)), Kind.CORRUPT,
                "Arrow compressed buffer of 4 bytes is shorter than its 8-byte length prefix");
    }

    @Test
    void testAnImplausiblePrefixIsCorrupt() {
        failsWith(READER.read(single(prefixed(-2, little(42)), 1)), Kind.CORRUPT,
                "Implausible Arrow buffer length: -2");
        failsWith(READER.read(single(prefixed((1L << 31) + 1, zstd(little(42))), 1)), Kind.CORRUPT,
                "Implausible Arrow buffer length: 2147483649");
    }

    @Test
    void testOutputShorterThanItsPrefixIsCorrupt() {
        final var body = prefixed(16, zstd(little(42)));
        failsWith(READER.read(single(body, 1)), Kind.CORRUPT, "Arrow buffer decompressed to 8, declared 16");
    }

    @Test
    void testOutputLongerThanItsPrefixIsCorrupt() {
        // The codec stops at the declared length, so the bytes past it are never allocated.
        final var body = prefixed(4, zstd(new byte[64]));
        failsWith(READER.read(single(body, 1)), Kind.CORRUPT, "Decompressed size exceeds the limit of 4 bytes");
    }

    @Test
    void testACodecMismatchIsCorrupt() {
        failsWith(READER.read(single(prefixed(8, lz4(little(42))), 1)), Kind.CORRUPT);
        failsWith(READER.read(single(prefixed(8, zstd(little(42))), 0)), Kind.CORRUPT);
    }

    @Test
    void testAnUnsupportedCompressionCodeIsCorrupt() {
        failsWith(READER.read(single(prefixed(8, zstd(little(42))), 2)), Kind.CORRUPT,
                "Unsupported Arrow compression code: 2");
    }

    @Test
    void testABufferPastTheBudgetIsCorrupt() {
        // A block under the cap whose buffer decompresses past it: the codec stops at the budget.
        final var storage = new MemoryStorage();
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("a", DataType.INT64,
                Collections.nCopies(4096, 0L), false))), new Schema(List.of(Field.of("a", DataType.INT64, false)))));
        ok(writer(ArrowCompression.ZSTD).write(storage, AT, table));
        final var options = ScanOptions.builder().maxRows(null).maxBytes(2000L).build();
        failsWith(READER.read(storage, AT, options), Kind.CORRUPT, "Decompressed size exceeds the limit of 2000 bytes");
        try (var batches = READER.batches(storage, AT, 100, options)) {
            failsWith(batches.toList().getFirst(), Kind.CORRUPT, "Decompressed size exceeds the limit of 2000 bytes");
        }
        // Unbounded, it reads.
        final var unbounded = ScanOptions.builder().maxRows(null).maxBytes(null).build();
        assertEquals(4096, ok(READER.read(storage, AT, unbounded)).size());
    }

    @Test
    void testABatchPastTheBudgetIsACompressionBomb() {
        // Column a decompresses to 4096 bytes, within the budget; column b is stored raw and takes it past.
        final var fields = List.of(Field.of("a", DataType.INT64, true), Field.of("b", DataType.INT8, true));
        final var a = prefixed(4096, zstd(new byte[4096]));
        final var b = prefixed(-1, new byte[512]);
        final var body = new ByteArrayOutputStream();
        body.writeBytes(a);
        body.writeBytes(new byte[(-a.length) & 7]);
        final var start = body.size();
        body.writeBytes(b);
        final var bytes = crafted(fields, 512, List.of(new Node(512, 0), new Node(512, 0)), List.of(new Slice(0, 0),
                new Slice(0, a.length), new Slice(0, 0), new Slice(start, b.length)), body.toByteArray(), 1);
        final var storage = new MemoryStorage();
        ok(storage.publish(AT, bytes));
        final var options = ScanOptions.builder().maxRows(null).maxBytes(4196L).build();
        failsWith(READER.read(storage, AT, options), Kind.CORRUPT, "Arrow batch decompresses to more than 4196 bytes "
                + "(compression bomb); pass ScanOptions.builder().maxBytes(null)");
        assertEquals(512, ok(READER.read(bytes)).size());
    }

    @Test
    void testAFileInMemoryReadsUnderTheCaps() {
        final var table = ok(Table.of("t", List.of(ok(IntegerColumn.of("a", DataType.INT64,
                Collections.nCopies(4096, 0L), false))), new Schema(List.of(Field.of("a", DataType.INT64, false)))));
        final var bytes = ok(writer(ArrowCompression.ZSTD).bytes(table));
        failsWith(READER.read(bytes, ScanOptions.builder().maxRows(null).maxBytes(2000L).build()), Kind.CORRUPT,
                "Decompressed size exceeds the limit of 2000 bytes");
        failsWith(READER.read(bytes, ScanOptions.builder().maxRows(100L).build()), Kind.LIMIT);
        assertEquals(4096, ok(READER.read(bytes)).size());
    }

    @Test
    void testABodyPastTheLargestArrayIsLimit() {
        // A plausible prefix, under 2 GiB, but past what one byte array holds, with no budget to stop it first.
        failsWith(READER.read(single(prefixed(1L << 31, zstd(little(42))), 1), ScanOptions.builder().maxRows(null)
                .maxBytes(null).build()), Kind.LIMIT);
    }

    @Test
    void testTheBodyIsRebuiltAtEightByteBoundaries() {
        final var body = new ByteArrayOutputStream();
        final var one = prefixed(3, zstd(new byte[]{1, 2, 3}));
        body.writeBytes(one);
        body.writeBytes(new byte[(-one.length) & 7]);
        final var start = body.size();
        final var two = prefixed(-1, new byte[]{4, 5});
        body.writeBytes(two);
        final var decoded = Bodies.decompress(body.toByteArray(), 0, body.size(), List.of(new Slice(0, one.length),
                new Slice(0, 0), new Slice(start, two.length)), 1, null);
        assertEquals(List.of(new Slice(0, 3), new Slice(8, 0), new Slice(8, 2)), decoded.slices());
        assertArrayEquals(new byte[]{1, 2, 3, 0, 0, 0, 0, 0, 4, 5, 0, 0, 0, 0, 0, 0}, decoded.bytes());
    }

    // The first record batch of a file and the absolute start of its body.
    private record First(Batch batch, int base) {
    }
}
