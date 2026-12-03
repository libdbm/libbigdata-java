package com.libdbm.bigdata.format.avro.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.internal.Checksums;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.AvroCodec;
import com.libdbm.bigdata.util.Varint;
import com.libdbm.compress.deflate.DeflateCodec;
import com.libdbm.compress.deflate.DeflateOptions;
import com.libdbm.compress.snappy.SnappyCodec;
import com.libdbm.compress.snappy.SnappyFormat;
import com.libdbm.compress.snappy.SnappyOptions;
import com.libdbm.compress.zstd.ZSTDCodec;
import com.libdbm.compress.zstd.ZSTDOptions;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * The blocks of one OCF read, decompressed against the read's byte caps; and the blocks of a write, compressed. A
 * streaming read charges each block's stored size against the compressed-input cap before the block is read. Each
 * block is bounded by what is left of the cap, a deflate block as it inflates and a snappy block by its declared
 * length before it is decoded; a snappy or zstandard block decoding to over 1 MiB and over 200 times its compressed
 * size is a decompression bomb. Failures throw a {@link Malformed}: LIMIT past the cap, CORRUPT for bad data or a
 * bomb, UNSUPPORTED for an unknown codec.
 */
public final class Blocks {

    /**
     * The most bytes one block may decompress to, whatever a read's total caps; a
     * block is decoded whole, so this bounds a streaming read.
     */
    public static final long MOST = 64L << 20;
    /**
     * A written block closes once its encoded records reach this size.
     */
    public static final int SIZE = 1 << 20;
    /**
     * The most a large block may expand.
     */
    private static final long RATIO = 200;
    /**
     * The decoded size below which a block is not held to {@link #RATIO}.
     */
    private static final long FLOOR = 1L << 20;
    private final Long cap;
    private final Long input;
    private long decompressed;
    private long compressed;

    /**
     * The blocks of a read under {@code cap} and {@code input}.
     *
     * @param cap   the most decompressed bytes the read's blocks may hold together, or null for no cap
     * @param input the most compressed bytes the read's blocks may hold together, or null for no cap
     */
    public Blocks(final Long cap, final Long input) {
        this.cap = cap;
        this.input = input;
    }

    /**
     * Fails for a negative block count, read before the block: a count of 0 is an empty block, which the
     * specification allows (pyiceberg writes one for an empty append).
     *
     * @param count the block's declared record count
     */
    public static void count(final long count) {
        if (count < 0) {
            throw Malformed.corrupt("Avro OCF block has a negative count: " + count);
        }
    }

    /**
     * Fails for a count the decompressed block cannot hold: the count is the input's to choose, so a record of a
     * positive smallest size bounds it by the block's bytes, and one that can take no bytes by the row cap. It is
     * checked after the block is decompressed.
     *
     * @param count  the block's declared record count
     * @param length the decompressed block's length
     * @param least  the fewest bytes a record takes ({@link Definition#least})
     */
    public static void holds(final long count, final int length, final long least) {
        if (least > 0 && count > length / least) {
            throw Malformed.corrupt("Avro OCF block declares " + count + " records in " + length + " bytes");
        }
        if (least == 0 && count > Limits.ROWS) {
            throw limit("Avro OCF block declares " + count + " records that take no bytes, over the " + Limits.ROWS
                    + "-row cap");
        }
    }

    /**
     * The blocks of {@code records}, each closed once it holds {@code rows} records or {@link #SIZE} bytes of encoded
     * records.
     *
     * @param encoder the encoder of the file's schema
     * @param codec   the codec of the file
     * @param records the records
     * @param sync    the file's sync marker
     * @param rows    the most records in a block
     * @return each block's bytes, in order
     */
    public static List<byte[]> blocks(final Encoder encoder, final AvroCodec codec,
            final List<? extends Map<String, ?>> records, final byte[] sync, final int rows) {
        final var out = new ArrayList<byte[]>();
        var body = new Sink();
        var count = 0;
        for (final var record : records) {
            encoder.encode(body, record);
            count++;
            if (count >= rows || body.size() >= SIZE) {
                out.add(frame(count, compress(codec, body.bytes()), sync));
                body = new Sink();
                count = 0;
            }
        }
        if (count > 0) {
            out.add(frame(count, compress(codec, body.bytes()), sync));
        }
        return out;
    }

    /**
     * A block of {@code count} records whose encoding, compressed, is {@code data}.
     */
    private static byte[] frame(final long count, final byte[] data, final byte[] sync) {
        final var sink = new Sink();
        sink.writeLong(count);
        sink.writeLong(data.length);
        sink.writeFixed(data);
        sink.writeFixed(sync);
        return sink.bytes();
    }

    /**
     * {@code raw} compressed with {@code codec}, as a block of the file stores it: raw deflate with no zlib header, a
     * raw snappy block followed by the big-endian CRC32 of {@code raw}, or one zstandard frame.
     *
     * @param codec the codec of the file
     * @param raw   the encoded records of the block
     * @return the block as stored
     */
    public static byte[] compress(final AvroCodec codec, final byte[] raw) {
        return switch (codec) {
            case NULL -> raw;
            case DEFLATE -> new DeflateCodec().compress(raw);
            case SNAPPY -> {
                final var out = new ByteArrayOutputStream();
                out.writeBytes(snappy().compress(raw));
                final var crc = Checksums.crc32(raw);
                for (var shift = 24; shift >= 0; shift -= 8) {
                    out.write((int) (crc >>> shift));
                }
                yield out.toByteArray();
            }
            // With a content checksum.
            case ZSTANDARD -> new ZSTDCodec(ZSTDOptions.defaults().withChecksum(true)).compress(raw);
        };
    }

    /**
     * The header of a file, as {@link Header#write} writes it.
     *
     * @param schema the schema JSON, written as given
     * @param codec  the codec of the file
     * @param sync   the file's sync marker
     * @return the header's bytes
     */
    public static byte[] head(final String schema, final AvroCodec codec, final byte[] sync) {
        final var sink = new Sink();
        Header.write(sink, schema, codec.label(), sync);
        return sink.bytes();
    }

    private static byte[] decompress(final String codec, final byte[] raw, final Long ceiling) {
        return switch (codec) {
            case "null" -> {
                if (ceiling != null && raw.length > ceiling) {
                    throw limit("Avro block (" + raw.length + " bytes) exceeds the remaining " + ceiling
                            + "-byte budget");
                }
                yield raw;
            }
            // No ratio guard: deflate reaches about 1000x on repetitive data, and the budget bounds the output.
            case "deflate" -> deflate(raw, ceiling);
            case "snappy" -> snappy(raw, ceiling);
            case "zstandard" -> {
                final var limit = ceiling == null ? Long.MAX_VALUE : ceiling;
                final var zstd = new ZSTDCodec(ZSTDOptions.defaults().withLimit(limit));
                final var out = switch (Malformed.result(zstd.decompress(raw))) {
                    case Ok<byte[], ErrorDetails>(var value) -> value;
                    case Err<byte[], ErrorDetails>(var error) when error.kind() == Kind.LIMIT -> throw limit(
                            "Avro zstandard block exceeds the remaining " + ceiling
                                    + "-byte budget (possible decompression bomb)");
                    case Err<byte[], ErrorDetails>(var error) -> throw new Malformed(error);
                };
                ratio(raw.length, out.length);
                yield out;
            }
            default -> throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Unsupported Avro codec: " + codec
                    + " (null, deflate, snappy and zstandard are supported)"));
        };
    }

    /**
     * Raw deflate through libcompress, failing the moment the output passes the ceiling, so a bomb never
     * materializes. Bytes after the final block are ignored, as zlib, {@code java.util.zip} and the Avro files
     * pyiceberg writes need, and a truncated stream gives what it holds; decoding its records
     * then fails.
     */
    private static byte[] deflate(final byte[] raw, final Long ceiling) {
        final var limit = ceiling == null ? Long.MAX_VALUE : ceiling;
        final var codec = new DeflateCodec(DeflateOptions.defaults().withLimit(limit).withPartial(true));
        return switch (Malformed.result(codec.decompress(raw))) {
            case Ok<byte[], ErrorDetails>(var value) -> value;
            case Err<byte[], ErrorDetails>(var error) when error.kind() == Kind.LIMIT -> throw limit(
                    "Avro deflate block exceeds the remaining " + ceiling
                            + "-byte budget (possible decompression bomb)");
            // zlib's message.
            case Err<byte[], ErrorDetails>(var error) when error.kind() == Kind.CORRUPT -> throw Malformed
                    .corrupt("Filter error, bad data");
            case Err<byte[], ErrorDetails>(var error) -> throw new Malformed(error);
        };
    }

    // A raw snappy block and a 4-byte big-endian CRC32 of the decoded bytes, its declared length checked first.
    private static byte[] snappy(final byte[] raw, final Long ceiling) {
        if (raw.length < 4) {
            throw Malformed.corrupt("Truncated Avro snappy block");
        }
        final var body = Arrays.copyOf(raw, raw.length - 4);
        final var declared = length(body);
        if (ceiling != null && declared > ceiling) {
            throw limit("Avro snappy block decompresses to " + declared + " bytes, over the remaining " + ceiling
                    + "-byte budget (possible decompression bomb)");
        }
        final var out = Malformed.unwrap(snappy(ceiling).decompress(body));
        ratio(body.length, out.length);
        final var end = raw.length;
        final var want = (raw[end - 4] & 0xFFL) << 24 | (raw[end - 3] & 0xFFL) << 16 | (raw[end - 2] & 0xFFL) << 8
                | raw[end - 1] & 0xFFL;
        if (Checksums.crc32(out) != want) {
            throw Malformed.corrupt("Avro snappy block CRC32 mismatch");
        }
        return out;
    }

    // The decoded length a snappy block starts with, a varint of at most five bytes.
    private static long length(final byte[] body) {
        final var read = Varint.read(body, 0, 5, "snappy length prefix");
        if (!read.ok()) {
            throw Malformed.corrupt("Invalid snappy length prefix");
        }
        return read.value().value();
    }

    // A block decoding to over 1 MiB and over RATIO times its compressed size is a bomb.
    private static void ratio(final long compressed, final long decoded) {
        if (compressed > 0 && decoded > FLOOR && decoded > compressed * RATIO) {
            throw Malformed.corrupt("Avro block decompression ratio " + decoded / compressed + "x exceeds " + RATIO
                    + "x (possible decompression bomb)");
        }
    }

    private static Malformed limit(final String message) {
        return new Malformed(new ErrorDetails(Kind.LIMIT, message));
    }

    /**
     * The raw Snappy block, with the default cap of 256 MiB.
     */
    private static SnappyCodec snappy() {
        return new SnappyCodec(SnappyOptions.defaults().withFormat(SnappyFormat.RAW));
    }

    /**
     * The raw Snappy block, its output capped at {@code ceiling} as the other codecs' are, or at 256 MiB.
     */
    private static SnappyCodec snappy(final Long ceiling) {
        final var options = SnappyOptions.defaults().withFormat(SnappyFormat.RAW);
        return new SnappyCodec(ceiling == null ? options : options.withLimit(ceiling));
    }

    /**
     * Charge a block of {@code size} stored bytes, in a file of {@code length} bytes, against the compressed-input
     * cap before it is read.
     *
     * @param size   the block's stored size, as its header declares it
     * @param length the file's length
     */
    public void reserve(final long size, final long length) {
        if (size < 0 || size > length) {
            throw Malformed.corrupt("Invalid Avro block size");
        }
        compressed += size;
        if (input != null && compressed > input) {
            throw limit("Avro OCF exceeds compressed=" + input
                    + " (compressed input); pass AvroOptions.builder().compressed(null) to allow it");
        }
    }

    /**
     * {@code raw} decompressed with {@code codec}, bounded by what is left of the cap, and charged against it.
     *
     * @param codec the {@code avro.codec} of the file
     * @param raw   the block as stored
     * @return the decompressed block
     */
    public byte[] inflate(final String codec, final byte[] raw) {
        final var left = cap == null ? null : cap - decompressed;
        final var block = decompress(codec, raw, left == null || left > MOST ? MOST : left);
        decompressed += block.length;
        if (cap != null && decompressed > cap) {
            throw limit("Avro OCF exceeds bytes=" + cap + " (decompressed); pass AvroOptions.builder().bytes(null) to "
                    + "allow it");
        }
        return block;
    }
}
