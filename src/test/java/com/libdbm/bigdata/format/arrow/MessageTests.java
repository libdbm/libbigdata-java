package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import com.libdbm.bigdata.format.arrow.internal.Frames;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import com.libdbm.bigdata.format.arrow.internal.Messages.Batch;
import com.libdbm.bigdata.format.arrow.internal.Messages.Block;
import com.libdbm.bigdata.format.arrow.internal.Messages.Index;
import com.libdbm.bigdata.format.arrow.internal.Messages.Message;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The RecordBatch and Footer messages of {@link Messages}, written and parsed, the reader's message checks, and the
 * framing of {@link Frames}: each against the reference bytes.
 */
class MessageTests {

    // The reference bytes for the record batch message and the footer of the calls below, then for an empty table
    // of one int64 column as a file and as a stream.
    private static final String BATCH = "1c000000000000000000000000000e001400120011000c00040000000e00000020000000000000001400000000030400"
            + "0c0018000c000800040000000c0000001400000048000000030000000000000000000000030000000000000000000000"
            + "000000000000000000000000000000000800000000000000080000000000000018000000000000000000000002000000"
            + "0300000000000000010000000000000003000000000000000000000000000000";

    private static final String ZSTD = "1c000000000000000000000000000e001800160015001000040000000e00000030000000000000000000000014000000"
            + "000304000c001c0010000c00080004000c00000020000000240000004800000003000000000000000000000008000800"
            + "070000000800000000000001020000000000000000000000080000000000000008000000000000002800000000000000"
            + "000000000100000003000000000000000100000000000000";

    private static final String LZ4 = "1c000000000000000000000000000e001800160015001000040000000e00000008000000000000000000000014000000"
            + "000304000c00180010000c00080004000c0000001c0000001c0000003000000003000000000000000800040000000000"
            + "080000000100000000000000000000000800000000000000000000000100000003000000000000000100000000000000";

    private static final String FOOTER = "1c000000000000000000000000000e0010000e0008000000040000000e0000000c0000004c0000000000040002000000"
            + "0800000000000000c80000000000000040000000000000001001000000000000c8000000000000008000000000000000"
            + "000000000c00080000000400000000000c00000004000000020000003800000004000000e2ffffff1000000000000501"
            + "0c0000000400040004000000010000006200120010000c000b000a000400000000000000120000001400000000000201"
            + "1800000008000c00080007000800000000000001400000000100000061000000";

    private static final String FILE = "4152524f57310000ffffffff800000001400000000000e000c000a0009000400000000000e0000001400000000010400"
            + "0c00080000000400000000000c0000000400000001000000180000000000120010000c000b000a000400000000000000"
            + "1200000014000000000002011800000008000c0008000700080000000000000140000000010000006100000000000000"
            + "ffffffff78000000180000000000000000000e000c000a0009000400000000000e00000014000000000304000c000c00"
            + "00000800040000000c000000080000002c00000002000000000000000000000000000000000000000000000000000000"
            + "00000000000000000000000001000000000000000000000000000000000000001c000000000000000000000000000e00"
            + "10000e0008000000040000000e0000000c00000034000000000004000100000090000000000000008000000000000000"
            + "0000000000000000000000000c00080000000400000000000c0000000400000001000000180000000000120010000c00"
            + "0b000a0004000000000000001200000014000000000002011800000008000c0008000700080000000000000140000000"
            + "0100000061000000a80000004152524f5731";

    private static final String STREAM = "ffffffff800000001400000000000e000c000a0009000400000000000e00000014000000000104000c00080000000400"
            + "000000000c0000000400000001000000180000000000120010000c000b000a0004000000000000001200000014000000"
            + "000002011800000008000c0008000700080000000000000140000000010000006100000000000000ffffffff00000000";

    private static final List<Node> NODES = List.of(new Node(3, 1), new Node(3, 0));
    private static final List<Slice> SLICES = List.of(new Slice(0, 0), new Slice(0, 8), new Slice(8, 24));
    private static final List<Field> FIELDS = List.of(Field.of("a", DataType.INT64), Field.of("b", DataType.STRING));
    private static final List<Block> BLOCKS = List.of(new Block(8, 200, 64), new Block(272, 200, 128));

    private static String hex(final byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }

    // The RecordBatch a message holds, read as a reader does.
    private static Result<Batch, ErrorDetails> parse(final byte[] bytes) {
        return Malformed.capture(() -> {
            final var flat = new Flat(bytes);
            final var message = Messages.message(flat);
            Messages.record(message, 0);
            return Messages.batch(flat, message.header());
        });
    }

    @Test
    void testTheRecordBatchBytes() {
        assertEquals(BATCH, hex(Messages.batch(3, NODES, SLICES, 32, ArrowCompression.NONE.code())));
        assertEquals(ZSTD, hex(Messages.batch(3, List.of(new Node(3, 1)),
                List.of(new Slice(0, 8), new Slice(8, 40)), 48, ArrowCompression.ZSTD.code())));
        assertEquals(LZ4, hex(Messages.batch(3, List.of(new Node(3, 1)), List.of(new Slice(0, 8)), 8,
                ArrowCompression.LZ4.code())));
    }

    @Test
    void testTheFooterBytes() {
        assertEquals(FOOTER, hex(Messages.footer(FIELDS, BLOCKS)));
    }

    @Test
    void testARecordBatchRoundTrips() {
        final var bytes = Messages.batch(3, NODES, SLICES, 32, -1);
        final var message = Messages.message(new Flat(bytes));
        assertEquals(Messages.RECORD, message.type());
        assertEquals(32, message.body());
        assertEquals(new Batch(3, NODES, SLICES, -1), ok(parse(bytes)));
        final var none = ok(parse(Messages.batch(0, List.of(), List.of(), 0, -1)));
        assertEquals(new Batch(0, List.of(), List.of(), -1), none);
    }

    @Test
    void testACompressedBatchKeepsItsCode() {
        for (final var compression : List.of(ArrowCompression.LZ4, ArrowCompression.ZSTD)) {
            final var batch = ok(parse(Messages.batch(3, NODES, SLICES, 32, compression.code())));
            assertEquals(compression.code(), batch.codec());
            assertEquals(SLICES, batch.slices());
        }
    }

    @Test
    void testAnUnsupportedCompressionCodeIsCorrupt() {
        final var error = failsWith(parse(Messages.batch(3, NODES, SLICES, 32, 2)), Kind.CORRUPT);
        assertEquals("Unsupported Arrow compression code: 2", error.message());
    }

    @Test
    void testAnInvalidFieldNodeIsCorrupt() {
        final var nodes = List.of(new Node(-1, 0), new Node(2, -1), new Node(2, 3));
        for (final var node : nodes) {
            final var error = failsWith(parse(Messages.batch(3, List.of(new Node(3, 0), node), SLICES, 32, -1)),
                    Kind.CORRUPT);
            assertEquals("Invalid Arrow field node (length=" + node.length() + ", nullCount=" + node.nulls() + ")",
                    error.message());
        }
        // Every value null is valid.
        ok(parse(Messages.batch(3, List.of(new Node(3, 3)), SLICES, 32, -1)));
    }

    @Test
    void testAVectorPastTheMessageIsCorrupt() {
        final var bytes = Messages.batch(3, NODES, SLICES, 32, -1);
        failsWith(parse(Arrays.copyOf(bytes, bytes.length - 16)), Kind.CORRUPT);
    }

    @Test
    void testTheFooterRoundTrips() {
        final var index = ok(Malformed.capture(() -> Messages.footer(new Flat(Messages.footer(FIELDS, BLOCKS)))));
        assertEquals(FIELDS, index.fields().stream().map(declared -> declared.field()).toList());
        assertEquals(BLOCKS, index.blocks());
        final Index empty = ok(Malformed.capture(() -> Messages.footer(new Flat(Messages.footer(List.of(),
                List.of())))));
        assertEquals(List.of(), empty.fields());
        assertEquals(List.of(), empty.blocks());
    }

    @Test
    void testAFooterSchemaIsUnderTheDepthCap() {
        var field = Field.of("leaf", DataType.INT64);
        for (var i = 0; i < Limits.DEPTH; i++) {
            field = Field.nested("s" + i, DataType.STRUCT, List.of(field));
        }
        final var bytes = Messages.footer(List.of(field), BLOCKS);
        final var error = failsWith(Malformed.capture(() -> Messages.footer(new Flat(bytes))), Kind.CORRUPT);
        assertEquals("Arrow schema nesting exceeds depth 100", error.message());
    }

    @Test
    void testOnlyARecordOrDictionaryBatchFollowsTheSchema() {
        ok(Malformed.capture(() -> {
            Messages.record(new Message(Messages.RECORD, 4, 0), 16);
            return true;
        }));
        ok(Malformed.capture(() -> {
            Messages.record(new Message(Messages.DICTIONARY, 4, 0), 16);
            return true;
        }));
        for (final var type : new int[]{0, Messages.SCHEMA, 4, 255}) {
            final var error = failsWith(Malformed.capture(() -> {
                Messages.record(new Message(type, 4, 0), 16);
                return true;
            }), Kind.CORRUPT);
            assertEquals("Unexpected Arrow message type " + type + " at byte 16", error.message());
        }
    }

    // The reference bytes, with the end marker added before the footer, as Arrow's file format requires.
    @Test
    void testTheFileFramingHasTheEndMarker() {
        final var fields = List.of(Field.of("a", DataType.INT64));
        final var out = new ByteArrayOutputStream();
        out.writeBytes(Frames.head());
        Frames.message(out, Messages.schema(fields), new byte[0]);
        final var offset = out.size();
        final var metadata = Frames.message(out,
                Messages.batch(0, List.of(new Node(0, 0)), List.of(new Slice(0, 0), new Slice(0, 0)), 0, -1),
                new byte[0]);
        out.writeBytes(Frames.tail(Messages.footer(fields, List.of(new Block(offset, metadata, 0)))));
        final var footer = FILE.length() - 2 * (168 + 10);
        assertEquals(FILE.substring(0, footer) + hex(Frames.end()) + FILE.substring(footer), hex(out.toByteArray()));
    }

    @Test
    void testTheStreamFraming() {
        final var out = new ByteArrayOutputStream();
        Frames.message(out, Messages.schema(List.of(Field.of("a", DataType.INT64))), new byte[0]);
        out.writeBytes(Frames.end());
        assertEquals(STREAM, hex(out.toByteArray()));
    }

    @Test
    void testAMessageIsPaddedTo8Bytes() {
        final var out = new ByteArrayOutputStream();
        final var metadata = new byte[13];
        Arrays.fill(metadata, (byte) 7);
        final var body = new byte[]{1, 2, 3, 4, 5, 6, 7, 8};
        assertEquals(24, Frames.message(out, metadata, body));
        assertEquals("ffffffff10000000" + "07".repeat(13) + "000000" + "0102030405060708", hex(out.toByteArray()));
        // Metadata already a multiple of 8 takes no padding.
        final var aligned = new ByteArrayOutputStream();
        assertEquals(24, Frames.message(aligned, new byte[16], new byte[0]));
        assertEquals(24, aligned.size());
    }

    @Test
    void testTheMarkers() {
        assertEquals("4152524f57310000", hex(Frames.head()));
        assertEquals("ffffffff00000000", hex(Frames.end()));
        // A file's stream ends with the end marker before the footer, as Arrow's file format requires; without it,
        // DuckDB's nanoarrow cannot read the file.
        assertArrayEquals(new byte[]{-1, -1, -1, -1, 0, 0, 0, 0, 9, 9, 2, 0, 0, 0, 'A', 'R', 'R', 'O', 'W', '1'},
                Frames.tail(new byte[]{9, 9}));
    }
}
