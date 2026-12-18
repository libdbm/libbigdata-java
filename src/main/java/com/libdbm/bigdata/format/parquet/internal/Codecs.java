package com.libdbm.bigdata.format.parquet.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetCompression;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.compress.Codec;
import com.libdbm.compress.deflate.GZIPCodec;
import com.libdbm.compress.deflate.GZIPOptions;
import com.libdbm.compress.lz4.LZ4Codec;
import com.libdbm.compress.lz4.LZ4Format;
import com.libdbm.compress.lz4.LZ4Options;
import com.libdbm.compress.noop.NoopCodec;
import com.libdbm.compress.snappy.SnappyCodec;
import com.libdbm.compress.snappy.SnappyFormat;
import com.libdbm.compress.snappy.SnappyOptions;
import com.libdbm.compress.zstd.ZSTDCodec;
import com.libdbm.compress.zstd.ZSTDOptions;

import java.util.Locale;
import java.util.Set;

/**
 * The Parquet codecs and the block codecs that decode them.
 */
public final class Codecs {

    /**
     * The codecs a page can be decoded from: all but LZO and Brotli.
     */
    private static final Set<CompressionCodec> READABLE = Set.of(CompressionCodec.UNCOMPRESSED,
            CompressionCodec.SNAPPY, CompressionCodec.GZIP, CompressionCodec.LZ4, CompressionCodec.ZSTD,
            CompressionCodec.LZ4_RAW);

    private Codecs() {
    }

    /**
     * The Parquet codec {@code compression} writes.
     *
     * @param compression the writer's compression
     * @return the codec recorded in the column metadata
     */
    public static CompressionCodec codec(final ParquetCompression compression) {
        return switch (compression) {
            case NONE -> CompressionCodec.UNCOMPRESSED;
            case SNAPPY -> CompressionCodec.SNAPPY;
            case GZIP -> CompressionCodec.GZIP;
            case ZSTD -> CompressionCodec.ZSTD;
            case LZ4_RAW -> CompressionCodec.LZ4_RAW;
        };
    }

    /**
     * Whether pages in {@code codec} can be decoded on read.
     *
     * @param codec the codec
     * @return true unless it is LZO or Brotli
     */
    public static boolean supported(final CompressionCodec codec) {
        return READABLE.contains(codec);
    }

    /**
     * The block codec for pages in {@code codec}, its output capped at {@code max} bytes, over {@code libcompress}. The
     * cap is the only bound before decoding for ZSTD and LZ4_RAW, which carry no cheap length prefix; a cap of 0
     * decodes only a page of nothing. Parquet's legacy {@code LZ4} is Hadoop framing, which libcompress reads again as
     * one raw block when the framing fails. ZSTD writes a content checksum. Throws {@link Malformed} (UNSUPPORTED) for
     * LZO and Brotli: the file is sound, the codec one this library does not decode.
     *
     * @param codec the page codec
     * @param max   the cap on a page's decoded size in bytes
     * @return the block codec
     */
    public static Codec codec(final CompressionCodec codec, final long max) {
        return codec(codec, max, ZSTDOptions.defaults().level());
    }

    /**
     * As {@link #codec(CompressionCodec, long)}, compressing ZSTD at {@code level}.
     *
     * @param codec the page codec
     * @param max   the cap on a page's decoded size in bytes
     * @param level the ZSTD level; other codecs ignore it
     * @return the block codec
     */
    public static Codec codec(final CompressionCodec codec, final long max, final int level) {
        return switch (codec) {
            // The no-op codec keeps its own cap: the reader checks the page's declared size.
            case UNCOMPRESSED -> new NoopCodec();
            case SNAPPY -> new SnappyCodec(SnappyOptions.defaults().withFormat(SnappyFormat.RAW).withLimit(max));
            case GZIP -> new GZIPCodec(GZIPOptions.defaults().withLimit(max));
            case LZ4 -> lz4(LZ4Format.HADOOP, max);
            case LZ4_RAW -> lz4(LZ4Format.RAW, max);
            case ZSTD -> new ZSTDCodec(ZSTDOptions.defaults().withLevel(level).withChecksum(true).withLimit(max));
            case LZO, BROTLI -> throw unsupported(codec);
        };
    }

    private static Codec lz4(final LZ4Format format, final long limit) {
        return new LZ4Codec(LZ4Options.defaults().withFormat(format).withLimit(limit));
    }

    /**
     * {@code payload} decoded from {@code codec} to at most {@code max} bytes. Parquet's legacy {@code LZ4}, when its
     * Hadoop framing fails, is read again as one raw block by libcompress, the form older parquet-cpp writes under the
     * same id; when both fail, the
     * Hadoop failure is returned.
     *
     * @param codec   the page codec
     * @param max     the cap on the decoded size in bytes
     * @param payload the stored bytes
     * @return the decoded bytes, CORRUPT, LIMIT past {@code max}, or UNSUPPORTED
     */
    public static Result<byte[], ErrorDetails> decompress(final CompressionCodec codec, final long max,
            final byte[] payload) {
        return Malformed.result(codec(codec, max).decompress(payload));
    }

    /**
     * The failure for pages in {@code codec}, which this library does not decode: UNSUPPORTED, the file itself sound.
     *
     * @param codec the codec
     * @return the failure, to throw
     */
    public static Malformed unsupported(final CompressionCodec codec) {
        return new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Unsupported Parquet codec: "
                + codec.name().toLowerCase(Locale.ROOT)));
    }
}
