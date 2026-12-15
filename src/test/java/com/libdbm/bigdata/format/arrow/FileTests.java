package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.format.arrow.internal.Encoder;
import com.libdbm.bigdata.format.arrow.internal.Flat;
import com.libdbm.bigdata.format.arrow.internal.Frames;
import com.libdbm.bigdata.format.arrow.internal.Messages;
import com.libdbm.bigdata.format.arrow.internal.Messages.Block;
import com.libdbm.bigdata.format.arrow.internal.Messages.Node;
import com.libdbm.bigdata.format.arrow.internal.Messages.Slice;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The file format in memory: {@link ArrowWriter#bytes} and {@link ArrowReader#read(byte[])}, with the handling of
 * corrupt bytes, and the footer, block, buffer and value-count checks from crafted files.
 */
class FileTests {

    static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    static final ArrowWriter WRITER = new ArrowWriter(ArrowOptions.defaults());

    static Column column(final String name, final DataType type, final Object... values) {
        return ok(ListColumn.of(name, type, Arrays.asList(values), true));
    }

    // A valid file: 50 non-null int64 ids.
    static byte[] valid() {
        final var ids = LongStream.range(0, 50).boxed().map(Object.class::cast).toList();
        final var field = Field.of("id", DataType.INT64, false);
        return ok(WRITER.bytes(ok(Table.of("t", List.of(ok(ListColumn.of("id", DataType.INT64, ids, false))),
                new Schema(List.of(field))))));
    }

    // A file of one batch whose columns are the given nodes and buffers over body, written as the writer frames it.
    private static byte[] crafted(final List<Field> fields, final long rows, final List<Node> nodes,
            final List<Slice> slices, final byte[] body) {
        final var out = new ByteArrayOutputStream();
        out.writeBytes(Frames.head());
        Frames.message(out, Messages.schema(fields), new byte[0]);
        final var offset = out.size();
        final var metadata = Frames.message(out, Messages.batch(rows, nodes, slices, body.length, -1), body);
        out.writeBytes(Frames.tail(Messages.footer(fields, List.of(new Block(offset, metadata, body.length)))));
        return out.toByteArray();
    }

    private static Map<Object, Object> map(final Object... pairs) {
        final var out = new LinkedHashMap<Object, Object>();
        for (var i = 0; i < pairs.length; i += 2) {
            out.put(pairs[i], pairs[i + 1]);
        }
        return out;
    }

    // The blocks of the file's footer.
    private static List<Block> blocks(final byte[] bytes) {
        final var size = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(bytes.length - 10);
        return Messages.footer(new Flat(bytes, bytes.length - 10 - size,
                size)).blocks();
    }

    @Test
    void testEveryCoreTypeRoundTripsInMemory() {
        final var day = Instant.parse("2024-02-29T00:00:00Z");
        final var moment = Instant.parse("2024-02-29T12:34:56.789012Z");
        final var fields = List.of(Field.of("n", DataType.NULL, true), Field.of("b", DataType.BOOLEAN, true),
                Field.of("i8", DataType.INT8, true), Field.of("i16", DataType.INT16, true),
                Field.of("i32", DataType.INT32, true), Field.of("i64", DataType.INT64, true),
                Field.of("f32", DataType.FLOAT32, true), Field.of("f64", DataType.FLOAT64, true),
                Field.of("s", DataType.STRING, true), Field.of("bin", DataType.BINARY, true),
                Field.of("d", DataType.DATE, true), Field.of("ts", DataType.TIMESTAMP, true),
                Field.of("t", DataType.TIME, true), Field.decimal("dec", 10, 2),
                Field.nested("l", DataType.LIST, List.of(Field.of("element", DataType.INT64, true))),
                Field.nested("st", DataType.STRUCT, List.of(Field.of("a", DataType.INT64, true),
                        Field.of("z", DataType.STRING, true))),
                Field.nested("m", DataType.MAP, List.of(Field.nested("key_value", DataType.STRUCT,
                        List.of(Field.of("key", DataType.STRING, false), Field.of("value", DataType.INT64, true)))
                        .withNullable(false))));
        final var columns = List.of(column("n", DataType.NULL, null, null, null),
                column("b", DataType.BOOLEAN, true, null, false), column("i8", DataType.INT8, -128L, null, 127L),
                column("i16", DataType.INT16, -32768L, null, 32767L),
                column("i32", DataType.INT32, (long) Integer.MIN_VALUE, null, (long) Integer.MAX_VALUE),
                column("i64", DataType.INT64, Long.MIN_VALUE, null, Long.MAX_VALUE),
                column("f32", DataType.FLOAT32, 1.5, null, -0.25),
                column("f64", DataType.FLOAT64, Math.PI, null, -1e300),
                column("s", DataType.STRING, "héllo", null, ""),
                column("bin", DataType.BINARY, new byte[]{1, 2}, null, new byte[0]),
                column("d", DataType.DATE, day, null, Instant.EPOCH),
                column("ts", DataType.TIMESTAMP, moment, null, Instant.EPOCH),
                column("t", DataType.TIME, Duration.ofSeconds(3_661, 5_000), null, Duration.ZERO),
                column("dec", DataType.DECIMAL, BigInteger.valueOf(12_345), null, BigInteger.valueOf(-1)),
                column("l", DataType.LIST, List.of(1L, 2L), null, List.of()),
                column("st", DataType.STRUCT, map("a", 1L, "z", "x"), null, map("a", null, "z", "y")),
                column("m", DataType.MAP, map("k", 1L), null, map()));
        final var table = ok(Table.of("t", columns, new Schema(fields)));
        final var back = ok(READER.read(ok(WRITER.bytes(table))));
        assertEquals("arrow_table", back.name());
        assertEquals(3, back.size());
        for (var i = 0; i < fields.size(); i++) {
            final var read = back.column(i).values();
            assertEquals(fields.get(i).name(), back.schema().get(i).name());
            assertEquals(fields.get(i).type(), back.schema().get(i).type());
            if (fields.get(i).type() == DataType.BINARY) {
                assertArrayEquals(new byte[]{1, 2}, (byte[]) read.getFirst());
                assertNull(read.get(1));
                assertArrayEquals(new byte[0], (byte[]) read.get(2));
            } else {
                assertEquals(columns.get(i).values(), read, fields.get(i).name());
            }
        }
        assertEquals(10, back.schema().field("dec").orElseThrow().precision());
        assertEquals(2, back.schema().field("dec").orElseThrow().scale());
    }

    @Test
    void testATableIsWrittenOneBatchPerRowsRows() {
        final var ids = LongStream.range(0, 250).boxed().map(Object.class::cast).toArray();
        final var table = ok(Table.of("t", List.of(column("id", DataType.INT64, ids)),
                new Schema(List.of(Field.of("id", DataType.INT64, true)))));
        final var writer = new ArrowWriter(ArrowOptions.builder().rows(100).build());
        final var bytes = ok(writer.bytes(table));
        assertEquals(3, blocks(bytes).size());
        final var back = ok(READER.read(bytes));
        assertEquals(Arrays.asList(ids), back.column(0).values());
    }

    @Test
    void testAnEmptyTableIsOneEmptyBatchAndReadsBackEmpty() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, true), Field.of("s", DataType.STRING,
                false)));
        final var bytes = ok(WRITER.bytes(Table.empty("t", schema)));
        assertEquals(1, blocks(bytes).size());
        final var back = ok(READER.read(bytes));
        assertEquals(0, back.size());
        assertEquals(schema, back.schema());
    }

    @Test
    void testAFileWithNoBatchesIsAnEmptyTableOfTheFooterSchema() {
        final var fields = List.of(Field.of("a", DataType.INT64, true), Field.of("b", DataType.STRING, true));
        final var out = new ByteArrayOutputStream();
        out.writeBytes(Frames.head());
        Frames.message(out, Messages.schema(fields), new byte[0]);
        out.writeBytes(Frames.tail(Messages.footer(fields, List.of())));
        final var back = ok(READER.read(out.toByteArray()));
        assertEquals("arrow_table", back.name());
        assertEquals(0, back.size());
        assertEquals(new Schema(fields), back.schema());
    }

    @Test
    void testTheWriterChecksItsOptions() {
        failsWith(new ArrowWriter(ArrowOptions.builder().rows(0).build()).bytes(Table.empty("t", new Schema(
                List.of()))), Kind.INVALID, "ArrowOptions.rows must be at least 1 (got 0)");
    }

    @Test
    void testAListWithNoChildIsInvalid() {
        final var table = ok(Table.of("t", List.of(column("l", DataType.LIST, List.of(1L))),
                new Schema(List.of(Field.of("l", DataType.LIST, true)))));
        failsWith(WRITER.bytes(table), Kind.INVALID, "l");
    }

    @Test
    void testANonNullableFieldHoldingNullsReadsNullable() {
        final var field = Field.of("a", DataType.INT64, false);
        final var encoded = Encoder.column(column("a", DataType.INT64, 1L, null), field.withNullable(true));
        final var body = new ByteArrayOutputStream();
        final var slices = encoded.buffers().stream().map(buffer -> Encoder.append(body, buffer, null)).toList();
        final var back = ok(READER.read(crafted(List.of(field), 2, encoded.nodes(), slices, body.toByteArray())));
        assertTrue(back.schema().fields().getFirst().nullable());
        assertEquals(Arrays.asList(1L, null), back.column(0).values());
    }

    @Test
    void testAMissingLeadingMagicIsReadByTheFooterAndAMissingTrailingOneIsCorrupt() {
        final var bytes = valid();
        // Without its leading magic the file is read by its footer, as pyarrow reads it; without its trailing magic
        // it is not a file.
        final var trailing = bytes.clone();
        bytes[0] = 'X';
        assertEquals(ok(READER.read(valid())).size(), ok(READER.read(bytes)).size());
        trailing[trailing.length - 1] = 'X';
        failsWith(READER.read(trailing), Kind.CORRUPT, "Not an Arrow IPC file (missing ARROW1 magic)");
    }

    @Test
    void testAFooterLengthPastTheFileIsCorrupt() {
        final var bytes = valid();
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putInt(bytes.length - 10, bytes.length);
        failsWith(READER.read(bytes), Kind.CORRUPT, "Invalid Arrow footer length: " + bytes.length);
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putInt(bytes.length - 10, -1);
        failsWith(READER.read(bytes), Kind.CORRUPT, "Invalid Arrow footer length: -1");
    }

    @Test
    void testABlockThatIsNotARecordBatchIsCorrupt() {
        // The block points at the Schema message, at byte 8.
        final var fields = List.of(Field.of("a", DataType.INT64, true));
        final var out = new ByteArrayOutputStream();
        out.writeBytes(Frames.head());
        final var metadata = Frames.message(out, Messages.schema(fields), new byte[0]);
        out.writeBytes(Frames.tail(Messages.footer(fields, List.of(new Block(8, metadata, 0)))));
        failsWith(READER.read(out.toByteArray()), Kind.CORRUPT,
                "Expected a RecordBatch message in a record batch block");
    }

    @Test
    void testABlockPastTheDefaultCapIsLimit() {
        // A footer block declaring a 1.5 GB body: the default cap refuses it before its bytes are read.
        final var fields = List.of(Field.of("a", DataType.INT64, true));
        final var out = new ByteArrayOutputStream();
        out.writeBytes(Frames.head());
        out.writeBytes(Frames.tail(Messages.footer(fields, List.of(new Block(8, 8, 1_500_000_000L)))));
        failsWith(READER.read(out.toByteArray()), Kind.LIMIT, "exceeds maxBytes=" + (1L << 30));
        failsWith(READER.read(out.toByteArray(), ScanOptions.builder().maxRows(null).maxBytes(null).build()),
                Kind.CORRUPT, "exceed the");
    }

    @Test
    void testABlockWithoutAContinuationMarkerIsCorrupt() {
        final var fields = List.of(Field.of("a", DataType.INT64, true));
        final var out = new ByteArrayOutputStream();
        out.writeBytes(Frames.head());
        out.writeBytes(Frames.tail(Messages.footer(fields, List.of(new Block(0, 8, 0)))));
        failsWith(READER.read(out.toByteArray()), Kind.CORRUPT, "Invalid record batch (missing continuation marker)");
    }

    @Test
    void testABlockOutsideTheFileIsCorrupt() {
        final var fields = List.of(Field.of("a", DataType.INT64, true));
        final var out = new ByteArrayOutputStream();
        out.writeBytes(Frames.head());
        out.writeBytes(Frames.tail(Messages.footer(fields, List.of(new Block(4096, 8, 0)))));
        final var bytes = out.toByteArray();
        failsWith(READER.read(bytes), Kind.CORRUPT, "Corrupt Arrow footer block: bytes [4096, 4104) exceed the "
                + bytes.length + "-byte buffer");
        // A range whose end would overflow a 64-bit position is still outside the file.
        final var far = new ByteArrayOutputStream();
        far.writeBytes(Frames.head());
        far.writeBytes(Frames.tail(Messages.footer(fields, List.of(new Block(Long.MAX_VALUE - 4, 8, 0)))));
        failsWith(READER.read(far.toByteArray()), Kind.CORRUPT, "Corrupt Arrow footer block");
    }

    @Test
    void testABufferOutsideTheBodyIsCorrupt() {
        final var fields = List.of(Field.of("a", DataType.INT64, true));
        failsWith(READER.read(crafted(fields, 1, List.of(new Node(1, 0)), List.of(new Slice(0, 0), new Slice(8, 8)),
                new byte[8])), Kind.CORRUPT, "Arrow buffer out of body bounds (offset=8, length=8, body=8)");
        failsWith(READER.read(crafted(fields, 1, List.of(new Node(1, 0)), List.of(new Slice(0, 0),
                new Slice(Long.MAX_VALUE, 8)), new byte[8])), Kind.CORRUPT, "Arrow buffer out of body bounds");
    }

    @Test
    void testTooFewNodesOrBuffersForTheSchemaIsCorrupt() {
        final var fields = List.of(Field.of("a", DataType.INT64, true), Field.of("b", DataType.INT64, true));
        failsWith(READER.read(crafted(fields, 1, List.of(new Node(1, 0)), List.of(new Slice(0, 0), new Slice(0, 8)),
                new byte[8])), Kind.CORRUPT, "Arrow record batch has 1 nodes and 2 buffers; the schema needs 2 and 4");
    }

    @Test
    void testMoreValuesThanTheBodyCanHoldIsCorrupt() {
        // A Null column has no buffers, so nothing but the value count bounds its rows.
        final var fields = List.of(Field.of("n", DataType.NULL, true));
        failsWith(READER.read(crafted(fields, 20_000_000, List.of(new Node(20_000_000, 0)), List.of(), new byte[0])),
                Kind.CORRUPT, "Arrow record batch declares more than 10000000 values across its field nodes for a "
                        + "0-byte body");
        failsWith(READER.read(crafted(fields, 1, List.of(new Node(Long.MAX_VALUE, 0), new Node(Long.MAX_VALUE, 0)),
                List.of(), new byte[0])), Kind.CORRUPT, "declares more than 10000000 values");
    }

    @Test
    void testColumnsOfDifferentLengthsAreCorrupt() {
        final var fields = List.of(Field.of("a", DataType.NULL, true), Field.of("b", DataType.NULL, true));
        failsWith(READER.read(crafted(fields, 2, List.of(new Node(2, 2), new Node(3, 3)), List.of(), new byte[0])),
                Kind.CORRUPT, "Column b has length 3, expected 2");
    }

    @Test
    void testAnArrowFileWithAnOversizedDeclaredFooterIsRejected() {
        assertTrue(Limits.FOOTER > 0);
        failsWith(READER.read(new byte[64]), Kind.CORRUPT);
        // A footer length past the cap, within a file large enough to hold it, is still CORRUPT.
        final var bytes = valid();
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putInt(bytes.length - 10, Integer.MAX_VALUE);
        failsWith(READER.read(bytes), Kind.CORRUPT, "Invalid Arrow footer length: " + Integer.MAX_VALUE);
    }

    @Nested
    class CorruptHandling {

        @Test
        void testAFooterBlockPastEOFThrowsFormatExceptionNotRangeError() {
            final var bytes = valid();
            ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putLong(bytes.length - 18, 0x7FFFFFFFFFFFL);
            failsWith(READER.read(bytes), Kind.CORRUPT);
        }

        @Test
        void testATruncatedArrowFileThrowsFormatExceptionNotRangeError() {
            final var bytes = valid();
            failsWith(READER.read(Arrays.copyOf(bytes, bytes.length / 2)), Kind.CORRUPT);
        }

        @Test
        void testAnySingleCorruptedByteReadsOrFailsWithADomainError() {
            final var bytes = valid();
            for (var i = 0; i < bytes.length; i++) {
                for (final var value : new int[]{0x00, 0x7F, 0xFF}) {
                    final var corrupt = bytes.clone();
                    corrupt[i] = (byte) value;
                    final var at = i;
                    try {
                        if (READER.read(corrupt) instanceof Err<Table, ErrorDetails>(var error)) {
                            // A flipped type code can name a real but unsupported type, and a flipped length a
                            // block past the default cap.
                            assertTrue(error.kind() == Kind.CORRUPT || error.kind() == Kind.UNSUPPORTED
                                    || error.kind() == Kind.LIMIT,
                                    () -> "byte " + at + " set to " + value + ": " + error);
                        }
                    } catch (final RuntimeException error) {
                        fail("byte " + at + " set to " + value + " threw " + error, error);
                    }
                }
            }
        }
    }

    /**
     * A UTC timestamp is written with the "UTC" zone and a local one, marked {@link ParquetWriter#LOCAL}, without a
     * zone; a timestamp read without a zone is marked local. So each keeps what it is through Arrow, and on through
     * Parquet.
     */
    @Test
    void testATimestampKeepsWhetherItIsLocal() {
        final var utc = Field.of("utc", DataType.TIMESTAMP, true);
        final var local = Field.of("local", DataType.TIMESTAMP, true).withMetadata(Map.of(ParquetWriter.LOCAL, true));
        final var at = Instant.parse("2024-01-02T03:04:05Z");
        final var table = ok(Table.rows("t", List.of(Map.of("utc", at, "local", at)), new Schema(List.of(utc,
                local))));
        final var storage = new MemoryStorage();
        final var arrow = ok(Location.parse("mem://zones/t.arrow"));
        ok(WRITER.write(storage, arrow, table));
        final var back = ok(READER.read(storage, arrow, ScanOptions.defaults()));
        assertEquals(Map.of(), back.schema().field("utc").orElseThrow().metadata());
        assertEquals(Map.of(ParquetWriter.LOCAL, true), back.schema().field("local").orElseThrow().metadata());
        final var parquet = ok(Location.parse("mem://zones/t.parquet"));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, parquet, back));
        final var again = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, parquet,
                ScanOptions.defaults()));
        assertEquals(Map.of(ParquetWriter.LOCAL, true), again.schema().field("local").orElseThrow().metadata());
        assertEquals(at, ok(again.column("local")).orElseThrow().value(0));
    }
}
