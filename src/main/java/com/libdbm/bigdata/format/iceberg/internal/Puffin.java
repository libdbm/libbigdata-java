package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.zip.CRC32;

/**
 * Version 3 deletion vectors in Puffin files. A Puffin file is the magic {@code PFA1}, its
 * blobs, and a footer: the magic, a JSON payload listing the blobs, the payload's length (a little-endian u32), four
 * flag bytes and the magic again. A {@code deletion-vector-v1} blob is a big-endian u32 length (of what follows, up
 * to the checksum), the magic {@code D1 D3 39 64}, the vector in the portable 64-bit Roaring form, and a big-endian
 * CRC-32 of the magic and the vector. Every count read is checked against the file before it allocates or drives a
 * read; failures throw a {@link Malformed}.
 */
public final class Puffin {

    /**
     * The magic that opens a Puffin file and its footer.
     */
    private static final byte[] MAGIC = "PFA1".getBytes(StandardCharsets.US_ASCII);

    /**
     * The magic of a {@code deletion-vector-v1} blob.
     */
    private static final byte[] VECTOR = {(byte) 0xD1, (byte) 0xD3, 0x39, 0x64};

    /**
     * The blob type of a deletion vector.
     */
    private static final String TYPE = "deletion-vector-v1";

    /**
     * The bytes after the footer's payload: its length, the flags and the magic.
     */
    private static final int TAIL = 12;

    private Puffin() {
    }

    /**
     * The deletion vector of the {@code length} bytes at {@code offset} of the Puffin file at {@code location}, as
     * the manifest entry's {@code content_offset} and {@code content_size_in_bytes} place it. The file's opening
     * magic and footer are checked, and the footer must list a {@code deletion-vector-v1} blob at that place; the
     * vector must hold exactly {@code cardinality} positions (the entry's {@code record_count}).
     *
     * @param storage     where the file is
     * @param location    the Puffin file
     * @param offset      the blob's offset in the file
     * @param length      the blob's length
     * @param cardinality the count of deleted positions it must hold
     * @return the deleted positions
     * @throws Malformed CORRUPT for a bad magic, footer, blob length or checksum, a blob the footer does not list, or
     *                   a vector of another cardinality; LIMIT for a footer over the metadata cap; UNSUPPORTED for a
     *                   compressed footer; or the storage's failure
     */
    public static Roaring vector(final Storage storage, final Location location, final long offset,
            final long length, final long cardinality) {
        final var input = Malformed.unwrap(storage.open(location));
        try {
            final var start = footer(input, location, offset, length);
            if (offset < MAGIC.length || length < 12 || offset > start - length) {
                throw Malformed.corrupt("Iceberg deletion vector at offset " + offset + " of " + length + " bytes "
                        + "lies outside the blobs of Puffin file " + location);
            }
            if (length > Limits.VECTOR) {
                throw Malformed.corrupt("Iceberg deletion vector in " + location + " declares " + length
                        + " bytes, over the " + Limits.VECTOR + "-byte cap");
            }
            final var blob = read(input, offset, (int) length, location);
            final var buffer = ByteBuffer.wrap(blob);
            final var declared = Integer.toUnsignedLong(buffer.getInt(0));
            if (declared != length - 8) {
                throw Malformed.corrupt("Iceberg deletion vector in " + location + " declares " + declared
                        + " bytes but its blob holds " + (length - 8));
            }
            if (!Arrays.equals(blob, 4, 8, VECTOR, 0, 4)) {
                throw Malformed.corrupt("Iceberg deletion vector in " + location + " has a bad magic");
            }
            final var crc = new CRC32();
            crc.update(blob, 4, (int) declared);
            if (Integer.toUnsignedLong(buffer.getInt((int) length - 4)) != crc.getValue()) {
                throw Malformed.corrupt("Iceberg deletion vector in " + location + " fails its CRC-32 check "
                        + "(corrupt)");
            }
            return Malformed.unwrap(Roaring.deserialize(blob, 8, (int) declared - 4, cardinality));
        } finally {
            input.close();
        }
    }

    /**
     * Checks the file's opening magic and its footer, which must list a deletion vector at {@code offset} of
     * {@code length} bytes, and returns where the footer starts.
     */
    private static long footer(final Input input, final Location location, final long offset, final long length) {
        final var size = input.length();
        if (size < 2L * MAGIC.length + TAIL || !Arrays.equals(read(input, 0, MAGIC.length, location), MAGIC)) {
            throw Malformed.corrupt("Iceberg Puffin file " + location + " does not start with its magic");
        }
        final var tail = ByteBuffer.wrap(read(input, size - TAIL, TAIL, location)).order(ByteOrder.LITTLE_ENDIAN);
        final var payload = Integer.toUnsignedLong(tail.getInt(0));
        if (!Arrays.equals(tail.array(), 8, TAIL, MAGIC, 0, MAGIC.length)) {
            throw Malformed.corrupt("Iceberg Puffin file " + location + " does not end with its magic");
        }
        // The footer payload's length is checked against the file and the metadata cap before it is read.
        final var start = size - TAIL - payload - MAGIC.length;
        if (start < MAGIC.length) {
            throw Malformed.corrupt("Iceberg Puffin file " + location + " declares a " + payload + "-byte footer "
                    + "that does not fit its " + size + " bytes");
        }
        // One that fits its file is capped before it is read.
        if (payload > Limits.METADATA) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Iceberg Puffin file " + location + " declares a "
                    + payload + "-byte footer, over the " + Limits.METADATA + "-byte cap"));
        }
        if ((tail.get(4) & 1) != 0) {
            throw Malformed.unsupported("Iceberg Puffin file " + location + " has an LZ4-compressed footer, which "
                    + "is not supported");
        }
        if (!Arrays.equals(read(input, start, MAGIC.length, location), MAGIC)) {
            throw Malformed.corrupt("Iceberg Puffin file " + location + " has no magic before its footer");
        }
        final var text = new String(read(input, start + MAGIC.length, (int) payload, location),
                StandardCharsets.UTF_8);
        if (!(Malformed.unwrap(JSON.parse(text, true)) instanceof Map<?, ?> json)
                || !(json.get("blobs") instanceof Iterable<?> blobs)) {
            throw Malformed.corrupt("Iceberg Puffin file " + location + " has a malformed footer");
        }
        for (final var item : blobs) {
            if (item instanceof Map<?, ?> blob && TYPE.equals(blob.get("type"))
                    && Long.valueOf(offset).equals(blob.get("offset"))
                    && Long.valueOf(length).equals(blob.get("length"))) {
                return start;
            }
        }
        throw Malformed.corrupt("Iceberg Puffin file " + location + " lists no " + TYPE + " blob at offset "
                + offset + " of " + length + " bytes");
    }

    /**
     * Exactly {@code count} bytes at {@code offset}, CORRUPT when the file ends first.
     */
    private static byte[] read(final Input input, final long offset, final int count, final Location location) {
        final var bytes = Malformed.unwrap(input.read(offset, count));
        if (bytes.length != count) {
            throw Malformed.corrupt("Iceberg Puffin file " + location + " is truncated");
        }
        return bytes;
    }
}
