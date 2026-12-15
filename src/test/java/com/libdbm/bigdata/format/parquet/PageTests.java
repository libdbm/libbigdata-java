package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.Codecs;
import com.libdbm.bigdata.format.parquet.internal.encoding.Decoder;
import com.libdbm.bigdata.format.parquet.internal.reader.Budget;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.reader.Pages;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.format.parquet.internal.thrift.DataPageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.DataPageHeaderV2;
import com.libdbm.bigdata.format.parquet.internal.thrift.DictionaryPageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.Encoding;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageHeader;
import com.libdbm.bigdata.format.parquet.internal.thrift.PageType;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Statistics;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.zip.CRC32;

import static com.libdbm.bigdata.format.parquet.Chunks.concat;
import static com.libdbm.bigdata.format.parquet.Chunks.int32s;
import static com.libdbm.bigdata.format.parquet.Chunks.serialize;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pages, their headers, codecs and checksums, and the page decoder ({@link Pages}, {@link Decoder},
 * {@link Codecs#codec}): a large header, a corrupt page header, deprecated BIT_PACKED levels, a truncated PLAIN page,
 * the decoder's allocation caps, V2 page header validation, Hadoop LZ4 decoding and a cumulative Hadoop LZ4 bomb. The
 * bytes are an {@link Input} of a {@link MemoryStorage}.
 */
class PageTests {

    private static final Location FILE = ok(Location.parse("mem://test/page.bin"));

    /**
     * The default cap on a codec's output, 256 MiB.
     */
    private static final long MAX = 256L << 20;

    private static long crc32(final byte[] data) {
        final var crc = new CRC32();
        crc.update(data);
        return crc.getValue();
    }

    /**
     * A CORRUPT {@link Malformed}.
     */
    private static String corrupt(final Executable body) {
        final var error = assertThrows(Malformed.class, body);
        assertEquals(Kind.CORRUPT, error.details().kind(), error.details().message());
        return error.details().message();
    }

    /**
     * {@code bytes} as an open input.
     */
    private static Input input(final byte[] bytes) {
        final var storage = new MemoryStorage();
        ok(storage.publish(FILE, bytes));
        return ok(storage.open(FILE));
    }

    /**
     * A reader of the pages of {@code bytes}, uncompressed.
     */
    private static Pages pages(final Input input, final int length) {
        return new Pages(input, 0, length, CompressionCodec.UNCOMPRESSED, false, ParquetOptions.defaults().page());
    }

    /**
     * A V1 data page header with a {@code blob} as its statistics' min and max.
     */
    private static PageHeader large(final byte[] blob) {
        return new PageHeader(PageType.DATA_PAGE, 16, 16, null, new DataPageHeader(1, Encoding.PLAIN, Encoding.RLE,
                Encoding.RLE, new Statistics(null, null, null, null, blob, blob)), null, null);
    }

    /**
     * A V1 data page header stating {@code compressed} stored bytes, of one PLAIN value.
     */
    private static PageHeader sized(final int compressed) {
        return new PageHeader(PageType.DATA_PAGE, 1, compressed, null, new DataPageHeader(1, Encoding.PLAIN,
                Encoding.RLE, Encoding.RLE, null), null, null);
    }

    /**
     * A reader of {@code bytes}' pages, the pages at {@code skipped} (stored bytes by offset) passed over.
     */
    private static Pages skipping(final byte[] bytes, final Map<Long, Integer> skipped) {
        return skipping(bytes, skipped, ParquetOptions.defaults().page());
    }

    /**
     * A reader of {@code bytes}' pages under a page {@code cap}, the pages at {@code skipped} passed over.
     */
    private static Pages skipping(final byte[] bytes, final Map<Long, Integer> skipped, final long cap) {
        return new Pages(input(bytes), 0, bytes.length, CompressionCodec.UNCOMPRESSED, false, cap, new Budget(cap),
                skipped);
    }

    /**
     * {@code data} in Hadoop's framing, one outer block of one raw LZ4 chunk.
     */
    private static byte[] hadoop(final byte[] data) {
        final var block = Codecs.codec(CompressionCodec.LZ4_RAW, MAX).compress(data);
        return concat(big(data.length), big(block.length), block);
    }

    private static byte[] big(final int value) {
        return new byte[]{(byte) (value >>> 24), (byte) (value >>> 16), (byte) (value >>> 8), (byte) value};
    }

    private static byte[] ramp(final int count, final int step) {
        final var out = new byte[count];
        for (var i = 0; i < count; i++) {
            out[i] = (byte) (i * step % 256);
        }
        return out;
    }

    /**
     * A page an offset index skips whose header states minus its own length would bring the
     * reader back to it forever. It is bounded before it is skipped: CORRUPT, not a {@code StackOverflowError}.
     */
    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void testASkippedPageOfANegativeSizeIsCorrupt() {
        var found = 1;
        while (serialize(sized(-found)).length != found) {
            found++;
        }
        final var length = found;
        final var bytes = concat(serialize(sized(-length)), new byte[8]);
        final var message = corrupt(() -> skipping(bytes, Map.of(0L, length)).next());
        assertTrue(message.contains("Compressed Parquet page is -" + length), message);
    }

    /**
     * 100,000 skipped pages are passed over in a loop, the stack never deepening.
     */
    @Test
    void testManySkippedPagesArePassedOverInALoop() {
        final var page = concat(serialize(sized(1)), new byte[]{7});
        final var count = 100_000;
        final var bytes = new byte[page.length * (count + 1)];
        final var skipped = new HashMap<Long, Integer>();
        for (var i = 0; i <= count; i++) {
            System.arraycopy(page, 0, bytes, i * page.length, page.length);
            if (i < count) {
                skipped.put((long) i * page.length, page.length);
            }
        }
        final var pages = skipping(bytes, skipped);
        assertArrayEquals(new byte[]{7}, pages.next().data());
        assertNull(pages.next());
    }

    /**
     * A skipped page over the page cap is passed over, never read: the cap bounds only the pages read.
     */
    @Test
    void testASkippedPageOverTheCapIsPassedOver() {
        final var large = concat(serialize(sized(16)), new byte[16]);
        final var small = concat(serialize(sized(1)), new byte[]{7});
        final var bytes = concat(large, small);
        final var pages = skipping(bytes, Map.of(0L, large.length), 8);
        assertArrayEquals(new byte[]{7}, pages.next().data());
        assertNull(pages.next());
        assertEquals("Compressed Parquet page is 16 bytes, over the 8-byte ceiling",
                corrupt(() -> skipping(bytes, Map.of(), 8).next()));
    }

    /**
     * A skipped page whose size differs from its offset index entry is CORRUPT.
     */
    @Test
    void testASkippedPageOfAnotherSizeThanItsIndexStatesIsCorrupt() {
        final var page = concat(serialize(sized(1)), new byte[]{7});
        final var bytes = concat(page, page);
        assertEquals("Parquet page at offset 0 is " + page.length + " bytes, not the " + (page.length + 5)
                + " its offset index states", corrupt(() -> skipping(bytes, Map.of(0L, page.length + 5)).next()));
    }

    /**
     * A Parquet dictionary page with a negative count is corrupt.
     */
    @Test
    void testAParquetDictionaryPageWithANegativeCountIsCorrupt() {
        final var header = new PageHeader(PageType.DICTIONARY_PAGE, 0, 0, null, null, null,
                new DictionaryPageHeader(-1, Encoding.PLAIN, null));
        final var message = corrupt(() -> new Decoder(ParquetType.INT32, null, 1, 0, false).decode(header,
                new byte[0]));
        assertTrue(message.contains("value count: -1"), message);
    }

    @Nested
    class LargeHeader {

        private final byte[] blob = new byte[2000];

        {
            Arrays.fill(blob, (byte) 7);
        }

        @Test
        void testAPageHeaderOver1024BytesParsesWindowWidens() {
            final var bytes = serialize(large(blob));
            assertTrue(bytes.length > 1024);
            try (var input = input(bytes)) {
                final var result = pages(input, bytes.length).header();
                assertNotNull(result);
                assertEquals(PageType.DATA_PAGE, result.header().type());
                assertEquals(1, result.header().data().values());
                assertEquals(bytes.length, result.consumed());
            }
        }

        @Test
        void testAGenuinelyTruncatedHeaderStillThrowsFormatException() {
            final var full = serialize(large(blob));
            final var truncated = Arrays.copyOf(full, full.length - 800);
            try (var input = input(truncated)) {
                assertEquals("Parquet page header at offset 0 is corrupt or truncated (read " + truncated.length
                        + " of " + truncated.length + " bytes remaining, header cap 8388608)",
                        corrupt(() -> pages(input, truncated.length).header()));
            }
        }
    }

    @Nested
    class Resilience {

        @Nested
        class CorruptPageHeaderFailsLoud {

            @Test
            void testAHeaderLargerThanTheChunkThrowsFormatException() {
                // Field 1 as binary, declaring a 100-byte string, with only a few bytes following.
                final var bytes = new byte[]{0x18, 0x64, 0, 0, 0, 0, 0};
                try (var input = input(bytes)) {
                    corrupt(() -> pages(input, bytes.length).header());
                }
            }
        }

        /**
         * The page decoder's body on a page whose definition levels are BIT_PACKED.
         */
        @Nested
        class DeprecatedBITPACKEDLevels {

            private PageHeader page(final Encoding encoding) {
                return new PageHeader(PageType.DATA_PAGE, 16, 16, null,
                        new DataPageHeader(2, Encoding.PLAIN, encoding, Encoding.RLE, null), null, null);
            }

            private Decoder decoder() {
                return new Decoder(ParquetType.INT32, null, 1, 0, false);
            }

            @Test
            void testABITPACKEDDefinitionLevelIsRejectedNotSkipped() {
                final var message = corrupt(() -> decoder().body(page(Encoding.BIT_PACKED), new byte[16]));
                assertTrue(message.contains("definition-level encoding"), message);
            }

            @Test
            void testAnRLEDefinitionLevelIsStillAccepted() {
                assertDoesNotThrow(() -> decoder().body(page(Encoding.RLE), new byte[16]));
            }
        }

        /**
         * Through the page decoder's typed decode.
         */
        @Nested
        class PLAINTypedDecodeRejectsATruncatedPage {

            @Test
            void testShortBufferThrowsFormatExceptionNotARawRangeError() {
                final var decoder = new Decoder(ParquetType.INT32, null, 1, 0, false);
                assertEquals("Truncated PLAIN page: 10 values need 40 bytes, have 8",
                        corrupt(() -> decoder.typed(new byte[8], 0, 8, 10, Encoding.PLAIN, new int[10], 0)));
            }

            @Test
            void testAFullBufferStillDecodes() {
                final var decoder = new Decoder(ParquetType.INT32, null, 1, 0, false);
                final var out = new int[2];
                assertTrue(decoder.typed(int32s(7, 9), 0, 8, 2, Encoding.PLAIN, out, 0));
                assertArrayEquals(new int[]{7, 9}, out);
            }
        }
    }

    @Nested
    class ParquetDecoderAllocationGuards {

        private final Decoder decoder = new Decoder(ParquetType.INT32, null, 1, 0, false);

        @Test
        void testAPageOverClaimingPresentValuesThrowsFormatException() {
            assertEquals("Corrupt page: definition levels claim more present values (> 1) than the 1 decoded",
                    corrupt(() -> decoder.reconstruct(List.of(42), new int[]{1, 1})));
        }

        @Test
        void testAV2PageWithOverLongLevelLengthsThrowsFormatException() {
            final var header = new PageHeader(PageType.DATA_PAGE_V2, 4, 4, null, null,
                    new DataPageHeaderV2(1, 0, 1, Encoding.PLAIN, 9999, 0, null, null), null);
            assertEquals("Corrupt V2 page: definition-level length 9999 exceeds the page (4 bytes left)",
                    corrupt(() -> decoder.decode(header, new byte[4])));
        }

        @Test
        void testAV1PageTooShortForItsLevelLengthThrowsFormatException() {
            final var header = new PageHeader(PageType.DATA_PAGE, 2, 2, null,
                    new DataPageHeader(1, Encoding.PLAIN, Encoding.RLE, Encoding.RLE, null), null, null);
            assertEquals("Corrupt page: no room for the definition-level length (2 bytes left)",
                    corrupt(() -> decoder.body(header, new byte[2])));
        }

        @Nested
        class V2PageHeaderValidation {

            /**
             * Two values; definition levels [1, 0] as one bit-packed group, then one int32.
             */
            private final byte[] data = {0x03, 0x01, 7, 0, 0, 0};

            private PageHeader header(final int nulls, final int repetition, final int definition) {
                return new PageHeader(PageType.DATA_PAGE_V2, data.length, data.length, null, null,
                        new DataPageHeaderV2(2, nulls, 2, Encoding.PLAIN, definition, repetition, null, null), null);
            }

            @Test
            void testANegativeNullCountThrowsFormatException() {
                assertEquals("Corrupt V2 page: -2147483647 nulls of 2 values, level lengths 0/2",
                        corrupt(() -> decoder.body(header(-0x7fffffff, 0, 2), data)));
            }

            @Test
            void testANullCountAboveTheValueCountThrowsFormatException() {
                corrupt(() -> decoder.body(header(3, 0, 2), data));
            }

            @Test
            void testANegativeLevelLengthThrowsFormatException() {
                corrupt(() -> decoder.body(header(1, -1, 2), data));
                corrupt(() -> decoder.body(header(1, 0, -1), data));
            }

            @Test
            void testThePresentCountComesFromTheDefinitionLevels() {
                // The header claims no nulls; the levels show one.
                final var body = decoder.body(header(0, 0, 2), data);
                assertEquals(1, body.present());
                assertArrayEquals(new int[]{1, 0}, body.definitions());
                assertEquals(Arrays.asList(7, null), decoder.decode(header(0, 0, 2), data).values());
            }

            @Test
            void testNullsWithoutDefinitionLevelsThrowFormatException() {
                corrupt(() -> decoder.body(header(1, 0, 0), data));
            }
        }
    }

    /**
     * Hadoop LZ4 decoding, through {@link Codecs#codec}.
     */
    @Nested
    class HadoopLZ4Decode {

        @Test
        void testDecodesAMultiBlockHadoopFramedLZ4Payload() {
            final var first = ramp(500, 1);
            final var second = ramp(300, 7);
            assertArrayEquals(concat(first, second),
                    ok(Codecs.decompress(CompressionCodec.LZ4, MAX, concat(hadoop(first), hadoop(second)))));
        }

        @Test
        void testCumulativeOutputOverMaxSizeIsRejectedBomb() {
            final var framed = concat(hadoop(ramp(500, 1)), hadoop(ramp(500, 3)));
            assertEquals(1000, ok(Codecs.decompress(CompressionCodec.LZ4, 100000, framed)).length);
            // The budget is exceeded: LIMIT.
            failsWith(Codecs.decompress(CompressionCodec.LZ4, 600, framed), Kind.LIMIT);
        }
    }

    /**
     * The HADOOP framing falls back to one raw block on any failure, and reports the Hadoop error when the raw decode
     * fails too. The bytes do not decode as one raw block, so the result is the budget's LIMIT.
     */
    @Nested
    class HadoopLZ4CumulativeBombThrowsNoRawFallback8 {

        @Test
        void testAnOverCapMultiSubBlockFrameSurfacesTheBudgetError() {
            final var data = new byte[400];
            Arrays.fill(data, (byte) 65);
            final var block = Codecs.codec(CompressionCodec.LZ4_RAW, MAX).compress(data);
            final var frame = concat(big(800), big(block.length), block, big(block.length), block);
            failsWith(Codecs.decompress(CompressionCodec.LZ4, 500, frame), Kind.LIMIT,
                    "Decompressed size exceeds the limit of 500 bytes");
        }
    }

    @Nested
    class PageReading {

        /**
         * A V1 page of {@code payload}, with its checksum when {@code crc} is set.
         */
        private byte[] page(final byte[] payload, final int uncompressed, final Integer crc) {
            return concat(serialize(new PageHeader(PageType.DATA_PAGE, uncompressed, payload.length, crc,
                    new DataPageHeader(2, Encoding.PLAIN, Encoding.RLE, Encoding.RLE, null), null, null)), payload);
        }

        @Test
        void testThePagesOfAChunkAreReadInOrderThenNull() {
            final var chunk = concat(page(int32s(1, 2), 8, null), page(int32s(3, 4), 8, null));
            try (var input = input(chunk)) {
                final var pages = pages(input, chunk.length);
                assertArrayEquals(int32s(1, 2), pages.next().data());
                assertArrayEquals(int32s(3, 4), pages.next().data());
                assertNull(pages.next());
            }
        }

        @Test
        void testAPageChecksumIsVerifiedWhenAsked() {
            final var payload = int32s(1, 2);
            final var crc = (int) crc32(payload);
            final var good = page(payload, 8, crc);
            final var bad = page(payload, 8, crc + 1);
            try (var input = input(good)) {
                assertArrayEquals(payload, new Pages(input, 0, good.length, CompressionCodec.UNCOMPRESSED, true,
                        MAX).next().data());
            }
            try (var input = input(bad)) {
                // The offset where the page starts: its header's.
                assertEquals("Parquet page CRC mismatch at offset 0", corrupt(() -> new Pages(input, 0,
                        bad.length, CompressionCodec.UNCOMPRESSED, true, MAX).next()));
                assertArrayEquals(payload, new Pages(input, 0, bad.length, CompressionCodec.UNCOMPRESSED, false,
                        MAX).next().data());
            }
        }

        @Test
        void testACompressedPageOverTheCapIsRejectedBeforeItIsRead() {
            final var chunk = page(int32s(1, 2), 8, null);
            try (var input = input(chunk)) {
                assertEquals("Compressed Parquet page is 8 bytes, over the 7-byte ceiling", corrupt(() -> new Pages(
                        input, 0, chunk.length, CompressionCodec.UNCOMPRESSED, false, 7).next()));
            }
        }

        @Test
        void testADeclaredSizeOverTheCapIsImplausible() {
            final var chunk = page(int32s(1, 2), 9, null);
            try (var input = input(chunk)) {
                assertEquals("Implausible uncompressed page size 9 for 8 compressed bytes", corrupt(() -> new Pages(
                        input, 0, chunk.length, CompressionCodec.UNCOMPRESSED, false, 8).next()));
            }
        }

        @Test
        void testAPagePastTheChunkIsRejected() {
            final var chunk = page(int32s(1, 2), 8, null);
            try (var input = input(chunk)) {
                final var message = corrupt(() -> pages(input, chunk.length - 1).next());
                assertTrue(message.startsWith("Page data exceeds column chunk bounds"), message);
            }
        }

        @Test
        void testOutputPastTheDeclaredSizeIsRejected() {
            final var chunk = page(int32s(1, 2), 4, null);
            try (var input = input(chunk)) {
                // Uncompressed: the no-op codec returns the 8 bytes stored.
                assertEquals("Decompressed page 8 bytes exceeds declared 4",
                        corrupt(() -> pages(input, chunk.length).next()));
            }
        }

        @Test
        void testASnappyPayloadClaimingMoreThanThePageIsABomb() {
            final var payload = Codecs.codec(CompressionCodec.SNAPPY, MAX).compress(new byte[1000]);
            final var chunk = page(payload, 100, null);
            try (var input = input(chunk)) {
                assertEquals("Codec self-declared output 1000 exceeds the declared page size 100 (decompression"
                        + " bomb)",
                        corrupt(() -> new Pages(input, 0, chunk.length, CompressionCodec.SNAPPY, false,
                                MAX).next()));
            }
        }

        /**
         * An uncompressed V2 page's stored bytes are its declared size, as a decompressed page's are.
         */
        @Test
        void testAnUncompressedV2PageOfAnotherSizeThanDeclaredIsCorrupt() {
            final var levels = new byte[]{0x03, 0x01};
            final var values = int32s(7);
            final var header = new PageHeader(PageType.DATA_PAGE_V2, 7, 6, null, null,
                    new DataPageHeaderV2(2, 1, 2, Encoding.PLAIN, 2, 0, false, null), null);
            final var chunk = concat(serialize(header), levels, values);
            try (var input = input(chunk)) {
                assertEquals("Decompressed page 6 bytes, fewer than declared 7", corrupt(() -> new Pages(input, 0,
                        chunk.length, CompressionCodec.UNCOMPRESSED, false, MAX).next()));
            }
        }

        @Test
        void testAV2PageDecompressesOnlyItsValues() {
            final var levels = new byte[]{0x03, 0x01};
            final var values = int32s(7);
            final var compressed = Codecs.codec(CompressionCodec.SNAPPY, MAX).compress(values);
            final var header = new PageHeader(PageType.DATA_PAGE_V2, 6, 2 + compressed.length, null, null,
                    new DataPageHeaderV2(2, 1, 2, Encoding.PLAIN, 2, 0, null, null), null);
            final var chunk = concat(serialize(header), levels, compressed);
            try (var input = input(chunk)) {
                final var page = new Pages(input, 0, chunk.length, CompressionCodec.SNAPPY, false, MAX)
                        .next();
                assertArrayEquals(concat(levels, values), page.data());
            }
        }

        @Test
        void testBrotliAndLZOAreUnsupportedCodecs() {
            for (final var codec : List.of(CompressionCodec.BROTLI, CompressionCodec.LZO)) {
                final var error = assertThrows(Malformed.class, () -> Codecs.codec(codec, MAX));
                assertEquals(new ErrorDetails(Kind.UNSUPPORTED, "Unsupported Parquet codec: "
                        + codec.name().toLowerCase(Locale.ROOT)), error.details());
            }
        }
    }

    @Nested
    class DeclaredPageSize {

        private static PageHeader header(final int declared, final int compressed) {
            return new PageHeader(PageType.DATA_PAGE, declared, compressed, null, null, null, null);
        }

        @Test
        void testAPageDecompressingToOtherThanItsDeclaredSizeIsCorrupt() {
            final var raw = new byte[100];
            for (var i = 0; i < raw.length; i++) {
                raw[i] = (byte) (i % 7);
            }
            for (final var codec : List.of(CompressionCodec.SNAPPY, CompressionCodec.ZSTD)) {
                final var payload = Codecs.codec(codec, MAX).compress(raw);
                try (var input = input(new byte[0])) {
                    final var reader = new Pages(input, 0, 0, codec, false, MAX);
                    assertArrayEquals(raw, reader.decompress(header(100, payload.length), payload));
                    for (final var declared : List.of(99, 101)) {
                        corrupt(() -> reader.decompress(header(declared, payload.length), payload));
                    }
                }
            }
        }
    }

    /**
     * 'codecs &gt; Snappy reading', the page-reader case.
     */
    @Nested
    class SnappyReading {

        @Test
        void testDecompressesDataPageV2SnappyPagesLevelsStoredUncompressed() {
            final var location = Chunks.fixture("parquet-testing/data/datapage_v2.snappy.parquet");
            try (var input = ok(new LocalStorage().open(location))) {
                final var footer = ok(Malformed.capture(() -> Footer.read(input)));
                final var column = footer.groups().getFirst().columns().getFirst().metadata();
                final var start = column.dictionaryOffset() != null ? column.dictionaryOffset() : column.dataOffset();
                final var page = new Pages(input, start, column.compressed(), column.codec(), false, MAX)
                        .next();
                assertNotNull(page);
                assertTrue(page.data().length > 0);
            }
        }
    }
}
