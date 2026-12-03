package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.Codecs;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.reader.Pages;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.storage.LocalStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The page codecs over {@code libcompress} ({@link Codecs}): Parquet LZ4 pages and the codec chosen for each
 * compression. Parquet's legacy {@code LZ4} is Hadoop framing with {@code libbigdata}'s fallback to one raw block; a
 * cap of 0 is read as 1. The messages are {@code libcompress}'s.
 */
class CodecsTests {

    private static final long MAX = 256L << 20;
    private static final List<Page> NON_HADOOP = List.of(
            new Page(16, 0x548961aeL), new Page(9, 0x636a6553L), new Page(14, 0x7d631fc6L),
            new Page(9, 0x8a09c066L), new Page(24, 0x8bce8185L), new Page(10, 0x9f92cbe7L));

    static Stream<Arguments> files() {
        return Stream.of(
                Arguments.of("hadoop_lz4_compressed", CompressionCodec.LZ4, List.of(
                        new Page(16, 0x548961aeL), new Page(3, 0xdc18accdL), new Page(14, 0x7d631fc6L),
                        new Page(3, 0x357b09f8L), new Page(24, 0x8bce8185L), new Page(10, 0x4a658545L))),
                Arguments.of("hadoop_lz4_compressed_larger", CompressionCodec.LZ4,
                        List.of(new Page(400000, 0x1a4a4a70L))),
                Arguments.of("lz4_raw_compressed", CompressionCodec.LZ4_RAW, List.of(
                        new Page(32, 0x0f572674L), new Page(28, 0xbe669e80L), new Page(38, 0x932c5b96L))),
                Arguments.of("lz4_raw_compressed_larger", CompressionCodec.LZ4_RAW,
                        List.of(new Page(400000, 0x1a4a4a70L))),
                // Old parquet-cpp wrote the LZ4 codec as bare blocks: read by the raw fallback.
                Arguments.of("non_hadoop_lz4_compressed", CompressionCodec.LZ4, NON_HADOOP));
    }

    private static long crc32(final byte[] data) {
        final var crc = new CRC32();
        crc.update(data);
        return crc.getValue();
    }

    private static byte[] ascii(final String text) {
        return text.getBytes(StandardCharsets.ISO_8859_1);
    }

    /**
     * {@code length} bytes of {@code pattern}, repeated.
     */
    private static byte[] repeat(final String pattern, final int length) {
        final var source = ascii(pattern);
        final var data = new byte[length];
        for (var i = 0; i < length; i++) {
            data[i] = source[i % source.length];
        }
        return data;
    }

    private static byte[] concat(final byte[]... parts) {
        final var out = new ByteArrayOutputStream();
        for (final var part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }

    /**
     * {@code value} as a big-endian u32.
     */
    private static byte[] u32(final long value) {
        return new byte[]{(byte) (value >> 24), (byte) (value >> 16), (byte) (value >> 8), (byte) value};
    }

    /**
     * {@code data} as one raw block.
     */
    private static byte[] block(final byte[] data) {
        return Codecs.codec(CompressionCodec.LZ4_RAW, MAX).compress(data);
    }

    /**
     * Hadoop framing: one outer block holding one chunk.
     */
    private static byte[] hadoop(final byte[] data) {
        final var block = block(data);
        return concat(u32(data.length), u32(block.length), block);
    }

    /**
     * The pages are found by the reader, each decoded under its declared size, as a read decodes it.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("files")
    void testFixturePagesDecode(final String name, final CompressionCodec codec, final List<Page> expected) {
        final var location = Chunks.fixture("parquet-testing/data/" + name + ".parquet");
        try (var input = ok(new LocalStorage().open(location))) {
            final var footer = ok(Malformed.capture(() -> Footer.read(input)));
            final var actual = new ArrayList<Page>();
            for (final var group : footer.groups()) {
                for (final var chunk : group.columns()) {
                    final var column = chunk.metadata();
                    assertEquals(codec, column.codec(), name);
                    final var start = column.dictionaryOffset() != null ? column.dictionaryOffset()
                            : column.dataOffset();
                    final var pages = new Pages(input, start, column.compressed(), column.codec(), false, MAX);
                    for (var page = pages.next(); page != null; page = pages.next()) {
                        actual.add(new Page(page.data().length, crc32(page.data())));
                    }
                }
            }
            assertEquals(expected, actual);
        }
    }

    /**
     * A bare block under the Hadoop id decodes, capped at its size or not, to the bytes the raw codec gives.
     */
    @Test
    void testABareBlockUnderTheHadoopIdIsReadByTheRawFallback() {
        final var data = repeat("old parquet-cpp page ", 1000);
        assertArrayEquals(data, ok(Codecs.decompress(CompressionCodec.LZ4, data.length, block(data))));
        assertArrayEquals(data, ok(Codecs.decompress(CompressionCodec.LZ4, MAX, block(data))));
    }

    /**
     * The Hadoop error is reported: the raw fallback reads the zero length as a match at offset 0.
     */
    @Test
    void testAHadoopBlockDeclaring0BytesMayNotDecodeAny() {
        final var random = new Random(3);
        final var noise = new byte[500];
        random.nextBytes(noise);
        final var block = block(noise);
        failsWith(Codecs.decompress(CompressionCodec.LZ4, MAX, concat(u32(0), u32(block.length), block)),
                Kind.CORRUPT, "Hadoop LZ4 chunk decodes past its block");
    }

    @Test
    void testWhenBothFailTheHadoopErrorIsReported() {
        failsWith(Codecs.decompress(CompressionCodec.LZ4, MAX, new byte[]{0, 0, 1}), Kind.CORRUPT,
                "Truncated Hadoop LZ4 length");
    }

    /**
     * {@code codecFor}'s cap of 0 is read as 1, for each codec that writes, and the Hadoop page Arrow writes.
     */
    @Test
    void testAPageThatDecompressesToZeroBytesReadsAsEmpty() {
        for (final var codec : List.of(CompressionCodec.UNCOMPRESSED, CompressionCodec.SNAPPY, CompressionCodec.GZIP,
                CompressionCodec.ZSTD, CompressionCodec.LZ4_RAW)) {
            final var empty = Codecs.codec(codec, MAX).compress(new byte[0]);
            assertArrayEquals(new byte[0], ok(Codecs.decompress(codec, 0, empty)), codec.name());
        }
        assertArrayEquals(new byte[0], ok(Codecs.decompress(CompressionCodec.LZ4, 0, hadoop(new byte[0]))));
    }

    /**
     * A page's decoded size and the CRC32 of its decoded bytes.
     */
    private record Page(int size, long crc) {
    }
}
