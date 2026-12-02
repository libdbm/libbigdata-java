package com.libdbm.bigdata.util;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.io.ByteArrayOutputStream;

/**
 * Base-128 varints (unsigned LEB128) and zigzag, as Parquet's encodings, the Thrift compact protocol, Avro and Snappy
 * write them: one implementation for every format.
 */
public final class Varint {

    private Varint() {
    }

    /**
     * Append {@code value} to {@code out} as a varint, reading it as unsigned 64 bits: a negative takes ten bytes.
     */
    public static void write(final ByteArrayOutputStream out, final long value) {
        var rest = value;
        while ((rest & ~0x7fL) != 0) {
            out.write((int) ((rest & 0x7f) | 0x80));
            rest >>>= 7;
        }
        out.write((int) rest);
    }

    /**
     * The varint in {@code bytes} at {@code position}. {@link Kind#CORRUPT}, naming {@code label}, for one the buffer
     * ends inside or one longer than {@code max} bytes (ten for 64 bits).
     */
    public static Result<Read, ErrorDetails> read(final byte[] bytes, final int position, final int max,
                                                  final String label) {
        return read(bytes, position, bytes.length, max, label);
    }

    /**
     * The varint in {@code bytes} at {@code position}, reading no byte at or past {@code end}, so a varint in a slice
     * of a larger buffer never reads past the slice. {@link Kind#CORRUPT}, naming {@code label}, for one that runs
     * to {@code end} or is longer than {@code max} bytes.
     */
    public static Result<Read, ErrorDetails> read(final byte[] bytes, final int position, final int end,
                                                  final int max, final String label) {
        var value = 0L;
        var shift = 0;
        for (var at = position; at < position + max; at++) {
            if (at >= end) {
                return Result.fail(Kind.CORRUPT, "Truncated " + label + ": a varint runs past the end");
            }
            final var unit = bytes[at];
            value |= (long) (unit & 0x7f) << shift;
            if ((unit & 0x80) == 0) {
                return Result.ok(new Read(value, at + 1));
            }
            shift += 7;
        }
        return Result.fail(Kind.CORRUPT, label + " varint is longer than " + max + " bytes");
    }

    /**
     * {@code value} zigzag-encoded, so small magnitudes of either sign are small codes.
     */
    public static long zigzag(final long value) {
        return (value << 1) ^ (value >> 63);
    }

    /**
     * The value {@code code} zigzag-encodes; the shift is unsigned, so a code with bit 63 set decodes correctly.
     */
    public static long unzigzag(final long code) {
        return (code >>> 1) ^ -(code & 1);
    }

    /**
     * A varint read from a buffer.
     *
     * @param value the value
     * @param next  the position after the varint
     */
    public record Read(long value, int next) {
    }
}
