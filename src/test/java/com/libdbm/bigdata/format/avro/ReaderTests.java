package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.format.avro.internal.Blocks;
import com.libdbm.bigdata.format.avro.internal.Encoder;
import com.libdbm.bigdata.format.avro.internal.Parser;
import com.libdbm.bigdata.format.avro.internal.Sink;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The OCF reader over bytes: the header, block, codec and cap guards. The files come from the writer, or, where a
 * test needs a block the writer does not write, are built here with the encoder and the codecs.
 */
class ReaderTests {

    private static final String LONGS = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"a\",\"type\":\"long\"}]}";

    private static final String STRINGS = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"s\",\"type\":\"string\"}]}";

    private static final byte[] SYNC = "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    // The header the writer writes: magic, avro.schema and avro.codec, and the sync marker.
    private static Sink header(final String schema, final String codec) {
        final var sink = new Sink();
        sink.writeFixed(new byte[]{'O', 'b', 'j', 1});
        sink.writeLong(2);
        sink.writeString("avro.schema");
        sink.writeBytes(schema.getBytes(StandardCharsets.UTF_8));
        sink.writeString("avro.codec");
        sink.writeBytes(codec.getBytes(StandardCharsets.UTF_8));
        sink.writeLong(0);
        sink.writeFixed(SYNC);
        return sink;
    }

    // A file of one block holding count records in data, stored as given.
    private static byte[] file(final String schema, final String codec, final long count, final byte[] data) {
        final var sink = header(schema, codec);
        sink.writeLong(count);
        sink.writeBytes(data);
        sink.writeFixed(SYNC);
        return sink.bytes();
    }

    private static byte[] encode(final String schema, final List<? extends Map<String, ?>> records) {
        final var encoder = new Encoder(ok(Parser.parse(schema)));
        final var sink = new Sink();
        records.forEach(record -> encoder.encode(sink, record));
        return sink.bytes();
    }

    private static byte[] compress(final AvroCodec codec, final byte[] raw) {
        return Blocks.compress(codec, raw);
    }

    // An OCF of records under codec, in one block, from the writer.
    private static byte[] write(final String schema, final AvroCodec codec,
            final List<? extends Map<String, ?>> records) {
        return ok(new AvroWriter(AvroOptions.builder().codec(codec).build()).bytes(schema, records));
    }

    private static List<Map<String, Object>> rows(final String key, final int count, final Object value) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var index = 0; index < count; index++) {
            rows.add(Map.of(key, value));
        }
        return rows;
    }

    private static List<Map<String, Object>> longs(final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var index = 0; index < count; index++) {
            rows.add(Map.of("a", (long) index));
        }
        return rows;
    }

    private static AvroReader reader(final AvroOptions.Builder builder) {
        return new AvroReader(builder.build());
    }

    private static byte[] fixture(final String name) {
        try (InputStream in = Objects.requireNonNull(ReaderTests.class.getResourceAsStream(name))) {
            return in.readAllBytes();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static byte[] varint(final long value) {
        final var sink = new Sink();
        sink.writeLong(value);
        return sink.bytes();
    }

    private static byte[] concat(final byte[]... parts) {
        final var out = new ByteArrayOutputStream();
        Arrays.stream(parts).forEach(out::writeBytes);
        return out.toByteArray();
    }

    // A field the projection leaves out is skipped, not
    // decoded, so its string's UTF-8 is not checked, while a read of every field still finds it.
    @Test
    void testAFieldLeftOutIsSkippedNotDecoded() {
        final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                + "{\"name\":\"s\",\"type\":\"string\"},{\"name\":\"k\",\"type\":\"long\"}]}";
        final var record = concat(varint(2), new byte[]{(byte) 0xC3, 0x28}, varint(7));
        final var bytes = file(schema, "null", 1, record);
        failsWith(READER.read(bytes), Kind.CORRUPT, "Invalid UTF-8 in an Avro string");
        final var storage = new MemoryStorage();
        final var location = ok(Location.parse("mem://b/bad.avro"));
        ok(storage.publish(location, bytes));
        final var table = ok(READER.read(storage, location, ScanOptions.builder().projection(List.of("k")).build()));
        assertEquals(List.of(7L), table.column("k").value().orElseThrow().values());
    }

    @Nested
    class Caps {

        @Test
        void testReaderCapsTotalRecordsNullOptsOut() {
            final var bytes = write(LONGS, AvroCodec.NULL, longs(10));
            failsWith(reader(AvroOptions.builder().records(5L)).read(bytes), Kind.LIMIT,
                    "Avro OCF exceeds records=5; pass AvroOptions.builder().records(null) to allow it");
            assertEquals(10, ok(reader(AvroOptions.builder().records(null)).read(bytes)).size());
        }

        @Test
        void testADeflateBlockOverTheByteBudgetThrowsBeforeFullInflation() {
            final var bytes = write(STRINGS, AvroCodec.DEFLATE, rows("s", 200, "x".repeat(200)));
            failsWith(reader(AvroOptions.builder().bytes(1024L)).read(bytes), Kind.LIMIT,
                    "Avro deflate block exceeds the remaining 1024-byte budget (possible decompression bomb)");
            assertEquals(200, ok(reader(AvroOptions.builder().bytes(null)).read(bytes)).size());
        }

        @Test
        void testAHighlyCompressibleDeflateOCFFromTheWriterReadsBack() {
            final var bytes = write(STRINGS, AvroCodec.DEFLATE, rows("s", 2000, "x".repeat(1000)));
            assertEquals(2000, ok(READER.read(bytes)).size());
        }
    }

    @Nested
    class LogicalTypes {

        @Test
        void testDecodesDateTimestampDecimalFromAFastavroOCF() {
            final var rows = ok(READER.read(fixture("logical_types.avro")));
            assertEquals(1, rows.size());
            final var row = rows.getFirst();
            assertEquals(Instant.parse("2021-01-01T00:00:00Z"), row.get("d"));
            assertEquals(Instant.parse("2021-03-15T10:30:15Z"), row.get("ts"));
            final var amount = (Decimal) row.get("amt");
            assertEquals(BigInteger.valueOf(12345), amount.unscaled());
            assertEquals(2, amount.scale());
            assertEquals("123.45", amount.toString());
        }
    }

    @Nested
    class CollectionCardinality {

        @Test
        void testTheValueBudgetSpansTheBlockNotEachRecord() {
            final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                    + "{\"name\":\"a\",\"type\":{\"type\":\"array\",\"items\":\"null\"}}]}";
            // Two records of 6M nulls each in one block: each fits a per-record budget of 10M, together they exceed
            // the block's.
            final var record = concat(varint(6_000_000), varint(0));
            final var bytes = file(schema, "null", 2, concat(record, record));
            assertTrue(bytes.length < 250);
            failsWith(READER.read(bytes), Kind.CORRUPT, "over the remaining value budget (4000000)");
        }
    }

    @Nested
    class NamedTypesAndCodecs {

        @Test
        void testAZstandardOCFReads() {
            assertEquals(List.of(Map.of("id", 0L, "s", "v0"), Map.of("id", 1L, "s", "v1"), Map.of("id", 2L, "s", "v2")),
                    ok(READER.read(fixture("zstandard.avro"))));
        }

        @Test
        void testAnUnknownCodecIsUnsupported() {
            final var bytes = write(LONGS, AvroCodec.NULL, longs(1));
            // Rename the codec in the header from null to the unknown xzzz, which keeps every length intact.
            final var text = new String(bytes, StandardCharsets.ISO_8859_1);
            final var patched = text.replaceFirst("avro.codec\u0008null", "avro.codec\u0008xzzz")
                    .getBytes(StandardCharsets.ISO_8859_1);
            failsWith(READER.read(patched), Kind.UNSUPPORTED,
                    "Unsupported Avro codec: xzzz (null, deflate, snappy and zstandard are supported)");
        }
    }

    @Nested
    class Added {

        private static final String SCHEMA = "{\"type\":\"record\",\"name\":\"r\",\"fields\":["
                + "{\"name\":\"i\",\"type\":\"int\"},{\"name\":\"s\",\"type\":\"string\"},"
                + "{\"name\":\"n\",\"type\":[\"null\",\"double\"]},"
                + "{\"name\":\"b\",\"type\":{\"type\":\"array\",\"items\":\"bytes\"}}]}";

        private static List<Map<String, Object>> records(final int count) {
            final var records = new ArrayList<Map<String, Object>>();
            for (var index = 0; index < count; index++) {
                final var record = new LinkedHashMap<String, Object>();
                record.put("i", index);
                record.put("s", "row " + index);
                record.put("n", index % 2 == 0 ? null : index / 2.0);
                record.put("b", List.of(new byte[]{(byte) index}));
                records.add(record);
            }
            return records;
        }

        @ParameterizedTest
        @EnumSource(AvroCodec.class)
        void testEachCodecReads(final AvroCodec codec) {
            final var expected = records(500);
            final var rows = ok(READER.read(write(SCHEMA, codec, expected)));
            assertEquals(expected.size(), rows.size());
            for (var index = 0; index < rows.size(); index++) {
                final var row = rows.get(index);
                final var want = expected.get(index);
                assertEquals(List.of("i", "s", "n", "b"), List.copyOf(row.keySet()));
                assertEquals(want.get("i"), row.get("i"));
                assertEquals(want.get("s"), row.get("s"));
                assertEquals(want.get("n"), row.get("n"));
                assertArrayEquals(((List<?>) want.get("b")).toArray(), ((List<?>) row.get("b")).toArray());
            }
        }

        @Test
        void testAFileWithNoBlocksHasNoRecords() {
            assertEquals(List.of(), ok(READER.read(header(LONGS, "null").bytes())));
        }

        @Test
        void testRecordsSpanBlocks() {
            final var sink = header(LONGS, "deflate");
            for (final var start : List.of(0, 3)) {
                final var block = compress(AvroCodec.DEFLATE, encode(LONGS, longs(start + 3).subList(start,
                        start + 3)));
                sink.writeLong(3);
                sink.writeBytes(block);
                sink.writeFixed(SYNC);
            }
            assertEquals(longs(6), ok(READER.read(sink.bytes())));
            failsWith(reader(AvroOptions.builder().records(4L)).read(sink.bytes()), Kind.LIMIT, "records=4");
        }

        @Test
        void testAMissingCodecIsNull() {
            final var sink = new Sink();
            sink.writeFixed(new byte[]{'O', 'b', 'j', 1});
            sink.writeLong(-1);
            sink.writeLong(99);
            sink.writeString("avro.schema");
            sink.writeBytes(LONGS.getBytes(StandardCharsets.UTF_8));
            sink.writeLong(0);
            sink.writeFixed(SYNC);
            sink.writeLong(1);
            sink.writeBytes(encode(LONGS, longs(1)));
            sink.writeFixed(SYNC);
            assertEquals(longs(1), ok(READER.read(sink.bytes())));
        }

        @Test
        void testABadMagicIsCorrupt() {
            final var bytes = write(LONGS, AvroCodec.NULL, longs(1));
            bytes[3] = 2;
            failsWith(READER.read(bytes), Kind.CORRUPT, "Not an Avro OCF (bad magic)");
            failsWith(READER.read(new byte[]{'O', 'b'}), Kind.CORRUPT, "Truncated Avro data");
        }

        @Test
        void testAMissingSchemaIsCorrupt() {
            final var sink = new Sink();
            sink.writeFixed(new byte[]{'O', 'b', 'j', 1});
            sink.writeLong(0);
            sink.writeFixed(SYNC);
            failsWith(READER.read(sink.bytes()), Kind.CORRUPT, "Avro OCF missing avro.schema");
        }

        @Test
        void testABadSchemaIsCorrupt() {
            failsWith(READER.read(file("{\"type\":\"array\"}", "null", 1, new byte[0])), Kind.CORRUPT);
        }

        @Test
        void testANonRecordRootIsUnsupported() {
            failsWith(READER.read(file("\"long\"", "null", 1, varint(1))), Kind.UNSUPPORTED,
                    "Avro OCF schema root must be a record or a map");
        }

        @Test
        void testABadSyncMarkerIsCorrupt() {
            final var bytes = write(LONGS, AvroCodec.NULL, longs(2));
            bytes[bytes.length - 1] ^= 1;
            failsWith(READER.read(bytes), Kind.CORRUPT, "Avro block sync mismatch (corrupt or spliced OCF)");
        }

        @Test
        void testATruncatedBlockIsCorrupt() {
            final var bytes = write(LONGS, AvroCodec.NULL, longs(5));
            failsWith(READER.read(Arrays.copyOf(bytes, bytes.length - 20)), Kind.CORRUPT, "Truncated Avro data");
        }

        @Test
        void testABlockCountOverItsRecordsIsCorrupt() {
            failsWith(READER.read(file(LONGS, "null", 4, encode(LONGS, longs(3)))), Kind.CORRUPT,
                    "Avro OCF block declares 4 records in 3 bytes");
        }

        @Test
        void testABlockCountUnderItsRecordsIsCorrupt() {
            failsWith(READER.read(file(LONGS, "null", 2, encode(LONGS, longs(3)))), Kind.CORRUPT,
                    "Avro OCF block not fully consumed: declared record count is too small");
        }

        @Test
        void testANegativeBlockCountIsCorrupt() {
            // A count of 0 is an empty block, so records after it are left over.
            failsWith(READER.read(file(LONGS, "null", 0, encode(LONGS, longs(3)))), Kind.CORRUPT,
                    "Avro OCF block not fully consumed: declared record count is too small");
            failsWith(READER.read(file(LONGS, "null", -2, new byte[0])), Kind.CORRUPT,
                    "Avro OCF block has a negative count: -2");
        }

        @Test
        void testBadDeflateDataIsCorrupt() {
            final var data = new byte[64];
            Arrays.fill(data, (byte) 0xFF);
            failsWith(READER.read(file(LONGS, "deflate", 1, data)), Kind.CORRUPT, "Filter error, bad data");
        }

        @Test
        void testATruncatedDeflateBlockFailsOnItsRecords() {
            final var data = compress(AvroCodec.DEFLATE, encode(STRINGS, rows("s", 50, "a longer string")));
            // libcompress's 25 bytes, cut to 12, decode to 11 bytes, as java.util.zip decodes them; java.util.zip's 26,
            // cut to 13, decoded to 12.
            failsWith(READER.read(file(STRINGS, "deflate", 50, Arrays.copyOf(data, data.length / 2))),
                    Kind.CORRUPT, "Avro OCF block declares 50 records in 11 bytes");
        }

        @Test
        void testTheNullCodecOverTheByteBudgetIsALimit() {
            failsWith(reader(AvroOptions.builder().bytes(16L)).read(write(LONGS, AvroCodec.NULL, longs(20))),
                    Kind.LIMIT, "Avro block (20 bytes) exceeds the remaining 16-byte budget");
        }

        @Test
        void testTheByteBudgetSpansTheBlocks() {
            final var sink = header(LONGS, "null");
            for (var block = 0; block < 2; block++) {
                sink.writeLong(10);
                sink.writeBytes(encode(LONGS, longs(10)));
                sink.writeFixed(SYNC);
            }
            assertEquals(20, ok(reader(AvroOptions.builder().bytes(20L)).read(sink.bytes())).size());
            failsWith(reader(AvroOptions.builder().bytes(19L)).read(sink.bytes()), Kind.LIMIT,
                    "Avro block (10 bytes) exceeds the remaining 9-byte budget");
        }

        @Test
        void testASnappyBlockDeclaredOverTheBudgetIsALimit() {
            final var bytes = write(STRINGS, AvroCodec.SNAPPY, rows("s", 100, "y".repeat(100)));
            failsWith(reader(AvroOptions.builder().bytes(1000L)).read(bytes), Kind.LIMIT,
                    "Avro snappy block decompresses to 10200 bytes, over the remaining 1000-byte budget "
                            + "(possible decompression bomb)");
        }

        @Test
        void testASnappyCRCMismatchIsCorrupt() {
            final var bytes = write(LONGS, AvroCodec.SNAPPY, longs(5));
            bytes[bytes.length - 17] ^= 1;
            failsWith(READER.read(bytes), Kind.CORRUPT, "Avro snappy block CRC32 mismatch");
        }

        @Test
        void testABadSnappyBlockIsCorrupt() {
            failsWith(READER.read(file(LONGS, "snappy", 1, new byte[]{1, 2, 3})), Kind.CORRUPT,
                    "Truncated Avro snappy block");
            failsWith(READER.read(file(LONGS, "snappy", 1, new byte[]{0, 0, 0, 0})), Kind.CORRUPT,
                    "Invalid snappy length prefix");
            final var prefix = new byte[]{(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0, 0, 0, 0};
            failsWith(READER.read(file(LONGS, "snappy", 1, prefix)), Kind.CORRUPT, "Invalid snappy length prefix");
        }

        @Test
        void testAZstandardBlockOverTheBudgetIsALimit() {
            final var bytes = write(STRINGS, AvroCodec.ZSTANDARD, rows("s", 100, "z".repeat(100)));
            failsWith(reader(AvroOptions.builder().bytes(1000L)).read(bytes), Kind.LIMIT,
                    "Avro zstandard block exceeds the remaining 1000-byte budget (possible decompression bomb)");
        }

        @Test
        void testARatioBombIsCorrupt() {
            // 2 MiB of one byte compresses far past 200x: a bomb, though under the byte budget.
            final var bytes = write(STRINGS, AvroCodec.ZSTANDARD, rows("s", 2, "b".repeat(1 << 20)));
            failsWith(READER.read(bytes), Kind.CORRUPT, "x exceeds 200x (possible decompression bomb)");
            // Deflate has no ratio guard.
            assertEquals(2, ok(READER.read(write(STRINGS, AvroCodec.DEFLATE, rows("s", 2, "b".repeat(1 << 20)))))
                    .size());
        }

        @Test
        void testANegativeCapIsInvalid() {
            final var bytes = write(LONGS, AvroCodec.NULL, longs(1));
            failsWith(reader(AvroOptions.builder().records(-1L)).read(bytes), Kind.INVALID,
                    "AvroOptions.records must not be negative (got -1)");
            failsWith(AvroOptions.builder().bytes(-2L).build().check(), Kind.INVALID,
                    "AvroOptions.bytes must not be negative (got -2)");
            failsWith(AvroOptions.builder().compressed(-3L).build().check(), Kind.INVALID,
                    "AvroOptions.compressed must not be negative (got -3)");
        }

        @Test
        void testTheDefaults() {
            final var defaults = AvroOptions.defaults();
            assertEquals(new AvroOptions(10_000_000L, 1L << 30, 1L << 30, AvroCodec.DEFLATE, 10_000), defaults);
            assertTrue(defaults.check().ok());
        }

        @Test
        void testANullArgumentThrows() {
            assertThrows(NullPointerException.class, () -> new AvroReader(null));
            assertThrows(NullPointerException.class, () -> READER.read(null));
            assertThrows(NullPointerException.class, () -> AvroOptions.builder().codec(null).build());
        }
    }

    /**
     * A record of a field naming the next record twice, 31 deep: 2 KB of schema that expands to 2^30 columns. A
     * table read refuses it before any column is built, in linear time.
     */
    @Test
    @Tag("hostile")
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void testASchemaExpandingPastTheColumnCapIsALimit() {
        var schema = "{\"type\":\"record\",\"name\":\"L30\",\"fields\":[{\"name\":\"v\",\"type\":\"int\"}]}";
        for (var i = 29; i >= 0; i--) {
            schema = "{\"type\":\"record\",\"name\":\"L" + i + "\",\"fields\":[{\"name\":\"a\",\"type\":" + schema
                    + "},{\"name\":\"b\",\"type\":\"L" + (i + 1) + "\"}]}";
        }
        final var storage = new MemoryStorage();
        final var location = ok(Location.parse("mem://avro/wide.avro"));
        ok(storage.publish(location, file(schema, "null", 0, new byte[0])));
        failsWith(READER.read(storage, location, ScanOptions.defaults()), Kind.LIMIT,
                "Avro schema expands to more than the 65536 fields a table read allows");
        // A records read maps no columns; the schema's least value size is counted once a type.
        assertEquals(List.of(), ok(READER.read(file(schema, "null", 0, new byte[0]))));
    }

    /**
     * A fixed type of negative size is refused as the schema is read, with or without rows.
     */
    @Test
    void testAFixedOfNegativeSizeIsCorrupt() {
        final var schema = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"f\",\"type\":"
                + "{\"type\":\"fixed\",\"name\":\"n\",\"size\":-1}}]}";
        failsWith(READER.read(file(schema, "null", 0, new byte[0])), Kind.CORRUPT, "Avro fixed n has size -1");
    }
}
