package org.libdbm.bigdata.format.arrow.internal;

import org.libdbm.bigdata.core.internal.Limits;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.arrow.internal.Messages.Index;
import org.libdbm.bigdata.storage.Input;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Finds and parses the Footer of an Arrow IPC file. The file ends with the footer, its 32-bit length and the
 * {@code ARROW1} magic; the length must lie within the file and under {@link Limits#FOOTER}.
 */
public final class Footer {

    private static final byte[] MAGIC = Arrays.copyOf(Frames.head(), 6);

    private Footer() {
    }

    /**
     * The footer of the whole file held in {@code bytes}. Only the trailing magic is checked, so a file
     * whose leading magic is damaged is still read.
     *
     * @param bytes the file
     * @return the schema's fields and the dictionary and record batches' blocks
     * @throws Malformed CORRUPT for a missing magic, a footer length outside the file or past the cap, or a bad
     *                   footer; UNSUPPORTED as {@link Messages#schema(Flat, long)}
     */
    public static Index of(final byte[] bytes) {
        final var length = bytes.length;
        if (length < 12 || !magic(bytes, length - 6)) {
            throw Malformed.corrupt("Not an Arrow IPC file (missing ARROW1 magic)");
        }
        final var size = size(bytes, length - 10, length);
        return Messages.footer(new Flat(bytes, length - 10 - size, size));
    }

    /**
     * The footer of the file {@code input} reads, by range: the last 10 bytes (the footer's length and the trailing
     * magic), then the footer alone. Only the trailing magic is checked.
     *
     * @param input the file
     * @return the schema's fields and the dictionary and record batches' blocks
     * @throws Malformed CORRUPT for a file under 12 bytes, a missing magic, a footer length outside the file or past
     *                   the cap, or a bad footer; UNSUPPORTED as {@link Messages#schema(Flat, long)}; the storage's failure for a
     *                   read that fails
     */
    public static Index read(final Input input) {
        final var length = input.length();
        if (length < 12) {
            throw Malformed.corrupt("Not an Arrow IPC file (too small): " + length + " bytes");
        }
        final var tail = Malformed.unwrap(input.read(length - 10, 10));
        if (tail.length < 10 || !magic(tail, 4)) {
            throw Malformed.corrupt("Not an Arrow IPC file (missing ARROW1 magic)");
        }
        final var size = size(tail, 0, length);
        return Messages.footer(new Flat(Malformed.unwrap(input.read(length - 10 - size, size))));
    }

    /**
     * Whether the six bytes of {@code bytes} at {@code at} are the {@code ARROW1} magic.
     *
     * @param bytes the bytes
     * @param at    where the magic would start
     * @return true for the magic
     */
    public static boolean magic(final byte[] bytes, final int at) {
        return Arrays.equals(bytes, at, at + 6, MAGIC, 0, 6);
    }

    /**
     * The footer length stored at {@code at} of {@code bytes}, checked against a file of {@code length} bytes and
     * {@link Limits#FOOTER}.
     *
     * @param bytes  the bytes holding the length
     * @param at     where the 32-bit length is
     * @param length the file's length
     * @return the footer's length
     * @throws Malformed CORRUPT for a negative length, one past the file, or one past the cap
     */
    public static int size(final byte[] bytes, final int at, final long length) {
        final var size = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(at);
        if (size < 0 || size > length - 10 || size > Limits.FOOTER) {
            throw Malformed.corrupt("Invalid Arrow footer length: " + size);
        }
        return size;
    }
}
