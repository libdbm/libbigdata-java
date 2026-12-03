package com.libdbm.bigdata.core.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.LongStream;
import java.util.stream.StreamSupport;

/**
 * A mutable, compressed set of 64-bit values, and its portable serialized form, shared by Delta deletion vectors and
 * Iceberg position deletes. Membership over a large, often dense
 * set costs a few bits per value in the dense case.
 *
 * <p>The layout is the Roaring container model: a container per 16-bit window, keyed by the value's upper 48 bits, that
 * is a sorted array of 16-bit values while it holds at most 4,096 and a 65,536-bit word bitmap past that. The
 * containers are kept in key order, so {@link #values} is ascending (as unsigned 64-bit values). Nothing on the paths
 * of {@link #add}, {@link #contains} and {@link #values} boxes a value. An instance is not safe for use by several
 * threads at once.
 *
 * <p>The serialized form is the 64-bit {@code RoaringTreemap} layout Delta Lake uses: a little-endian u64 bucket
 * count, then per bucket, in increasing order, a u32 high key and the 32-bit portable bitmap of the values under it.
 * Array, bitmap and run containers are read; array and bitmap containers are written, with the no-run cookie and an
 * offset header. Every count read is checked against the bytes that remain before it is used
 * to allocate or to drive a loop, and the decoded count against a declared cardinality, or else
 * 2<sup>31</sup>; every failure is a CORRUPT Err.
 */
public final class Roaring {

    /**
     * The cookie of a 32-bit bitmap that may hold run containers; its upper 16 bits are the container count less 1.
     */
    static final int RUNS = 12_347;

    /**
     * The cookie of a 32-bit bitmap without run containers, followed by a u32 container count.
     */
    static final int PLAIN = 12_346;

    /**
     * The most values one array container holds; one more promotes it to a bitmap container.
     */
    private static final int ARRAY = 4_096;

    /**
     * The words of a bitmap container: 65,536 bits.
     */
    private static final int WORDS = 1_024;

    /**
     * The backstop on the total decoded count when the caller declares none. A run container amplifies 4 payload
     * bytes into up to 65,536 values, so the count checks alone do not bound the decode.
     */
    private static final long BACKSTOP = 1L << 31;

    private long[] keys = new long[4];
    private Container[] containers = new Container[4];
    private int size;
    private long cardinality;

    /**
     * An empty bitmap.
     */
    public Roaring() {
    }

    /**
     * The bitmap {@code bytes} serialize in the portable 64-bit treemap form, its decoded count capped at
     * 2<sup>31</sup>.
     *
     * @param bytes the serialized bitmap
     * @return Ok with the bitmap, or an Err of kind CORRUPT
     */
    public static Result<Roaring, ErrorDetails> deserialize(final byte[] bytes) {
        return decode(bytes, 0, bytes.length, BACKSTOP, false);
    }

    /**
     * The bitmap the {@code length} bytes of {@code bytes} at {@code offset} serialize, which must decode to exactly
     * {@code cardinality} values, a descriptor's cardinality. A run container
     * is refused before it is expanded past that count.
     *
     * @param bytes       the buffer holding the serialized bitmap
     * @param offset      where the bitmap starts
     * @param length      how many bytes it may take
     * @param cardinality the exact count of values declared for it
     * @return Ok with the bitmap, or an Err of kind CORRUPT
     */
    public static Result<Roaring, ErrorDetails> deserialize(final byte[] bytes, final int offset, final int length,
            final long cardinality) {
        return decode(bytes, offset, length, cardinality, true);
    }

    private static Result<Roaring, ErrorDetails> decode(final byte[] bytes, final int offset, final int length,
            final long limit, final boolean exact) {
        final var data = ByteBuffer.wrap(bytes, offset, length).slice().order(ByteOrder.LITTLE_ENDIAN);
        try {
            final var result = new Roaring();
            need(data, 8);
            final var buckets = data.getLong();
            // Each bucket takes at least 8 bytes: a 4-byte key and a 4-byte cookie.
            count(buckets, 8, data);
            var previous = -1L;
            for (var b = 0L; b < buckets; b++) {
                need(data, 4);
                final var key = Integer.toUnsignedLong(data.getInt());
                // Buckets are serialized in strictly increasing order: a duplicate would collapse in the bitmap yet
                // still count toward a declared cardinality, silently dropping deletes.
                if (key <= previous) {
                    throw new Bad("Roaring bucket keys not strictly increasing (got " + key + " after " + previous
                            + ")");
                }
                previous = key;
                bucket(data, key << 32, limit - result.cardinality, result);
            }
            if (exact && result.cardinality != limit) {
                throw new Bad("Roaring decoded " + result.cardinality + " values but the descriptor declared "
                        + limit);
            }
            return Result.ok(result);
        } catch (final Bad error) {
            return Result.fail(Kind.CORRUPT, error.getMessage());
        }
    }

    /**
     * Decodes one 32-bit portable bitmap into {@code result}, each value under {@code high}. {@code budget} is the
     * count of values still allowed: a container is refused before it is expanded past it.
     */
    private static void bucket(final ByteBuffer data, final long high, final long budget, final Roaring result) {
        need(data, 4);
        final var cookie = data.getInt();
        final boolean runs;
        final long declared;
        byte[] marks = null;
        if ((cookie & 0xFFFF) == RUNS) {
            runs = true;
            declared = (cookie >>> 16) + 1;
            marks = new byte[(int) (declared + 7) >>> 3];
            need(data, marks.length);
            data.get(marks);
        } else if (cookie == PLAIN) {
            runs = false;
            need(data, 4);
            declared = Integer.toUnsignedLong(data.getInt());
        } else {
            throw new Bad("Unknown Roaring cookie: " + Integer.toUnsignedLong(cookie));
        }
        // Checked against the bytes that remain (4 per descriptor) before allocating: a tiny payload declaring
        // 0xFFFFFFFF containers would otherwise allocate gigabytes.
        count(declared, 4, data);
        final var count = (int) declared;
        final var windows = new char[count];
        final var counts = new int[count];
        for (var i = 0; i < count; i++) {
            windows[i] = data.getChar();
            counts[i] = data.getChar() + 1;
            // Containers are serialized in strictly increasing window order, as the buckets are.
            if (i > 0 && windows[i] <= windows[i - 1]) {
                throw new Bad("Roaring container windows not strictly increasing (got " + (int) windows[i]
                        + " after " + (int) windows[i - 1] + ")");
            }
        }
        // The offset header is present unless the run cookie has fewer than 4 containers.
        if (!runs || count >= 4) {
            need(data, 4L * count);
            data.position(data.position() + 4 * count);
        }
        var added = 0L;
        for (var i = 0; i < count; i++) {
            final var prefix = high | (long) windows[i] << 16;
            if (runs && (marks[i >>> 3] & (1 << (i & 7))) != 0) {
                need(data, 2);
                final int pairs = data.getChar();
                for (var r = 0; r < pairs; r++) {
                    need(data, 4);
                    final int value = data.getChar();
                    final int length = data.getChar();
                    // A run must stay within its 16-bit container.
                    if (value + length > 0xFFFF) {
                        throw new Bad("Roaring run [" + value + ",+" + length + "] overflows its 16-bit container");
                    }
                    // The whole run is charged before it is expanded: 4 bytes become up to 65,536 values.
                    added += length + 1;
                    if (added > budget) {
                        throw bomb();
                    }
                    for (var v = value; v <= value + length; v++) {
                        result.add(prefix | v);
                    }
                }
            } else if (counts[i] <= ARRAY) {
                added += counts[i];
                if (added > budget) {
                    throw bomb();
                }
                need(data, 2L * counts[i]);
                for (var v = 0; v < counts[i]; v++) {
                    result.add(prefix | data.getChar());
                }
            } else {
                need(data, WORDS * 8);
                final var words = new long[WORDS];
                var held = 0;
                for (var w = 0; w < WORDS; w++) {
                    words[w] = data.getLong();
                    held += Long.bitCount(words[w]);
                }
                // Charged the values it holds, not the count it declares, before any is added.
                added += held;
                if (added > budget) {
                    throw bomb();
                }
                result.words(prefix >>> 16, words, held);
            }
        }
    }

    /**
     * Refuses an implausible element {@code count} read from untrusted input before it is used: it cannot exceed the
     * bytes remaining divided by the fewest bytes each element takes.
     */
    private static void count(final long count, final int minimum, final ByteBuffer data) {
        final var remaining = data.remaining();
        if (count < 0 || count > remaining / minimum) {
            throw new Bad("Roaring count " + count + " exceeds the " + remaining + " bytes remaining");
        }
    }

    /**
     * Refuses a read of {@code bytes} past the end as CORRUPT.
     */
    private static void need(final ByteBuffer data, final long bytes) {
        if (bytes > data.remaining()) {
            throw new Bad("Roaring bitmap truncated: " + bytes + " bytes needed at byte " + data.position() + " of "
                    + data.limit());
        }
    }

    private static Bad bomb() {
        return new Bad("Roaring bitmap decodes to more values than allowed (cardinality bomb); the declared "
                + "descriptor count or the safe backstop was exceeded");
    }

    /**
     * How many distinct values the bitmap holds.
     *
     * @return the count of values
     */
    public long cardinality() {
        return cardinality;
    }

    /**
     * Whether the bitmap holds no value.
     *
     * @return true when {@link #cardinality} is 0
     */
    public boolean isEmpty() {
        return cardinality == 0;
    }

    /**
     * Adds {@code value}; adding a value already held changes nothing.
     *
     * @param value the value
     */
    public void add(final long value) {
        final var key = value >>> 16;
        final var low = (char) value;
        var index = Arrays.binarySearch(keys, 0, size, key);
        if (index < 0) {
            index = -(index + 1);
            insert(index, key);
        }
        final var container = containers[index];
        if (container.add(low)) {
            cardinality++;
            if (container instanceof Array array && array.count > ARRAY) {
                containers[index] = new Bitmap(array);
            }
        }
    }

    /**
     * Whether the bitmap holds {@code value}.
     *
     * @param value the value
     * @return true when it is held
     */
    public boolean contains(final long value) {
        final var index = Arrays.binarySearch(keys, 0, size, value >>> 16);
        return index >= 0 && containers[index].contains((char) value);
    }

    /**
     * Every value the bitmap holds, ascending as unsigned 64-bit values, without materializing a set.
     *
     * @return the values
     */
    public LongStream values() {
        final var iterator = new Values();
        final var characteristics = Spliterator.ORDERED | Spliterator.DISTINCT | Spliterator.NONNULL;
        return StreamSupport.longStream(Spliterators.spliterator(iterator, cardinality, characteristics), false);
    }

    /**
     * A conservative estimate of the bitmap's resident bytes, for memory budgeting. The bitmap's own object and arrays
     * (a key and a container reference per slot), plus each container's backing store: an array container's 16-bit
     * values, a bitmap container's fixed 8 KiB of words.
     *
     * @return the estimated bytes
     */
    public long sizeInBytes() {
        var bytes = 32L + 16L * keys.length;
        for (var i = 0; i < size; i++) {
            bytes += containers[i].bytes();
        }
        return bytes;
    }

    /**
     * Adds the {@code held} values of a bitmap container's {@code words} under {@code key}: one container built from
     * the words when the key is new and they are more than an array container holds, as the serialized form keeps
     * them, else value by value.
     */
    private void words(final long key, final long[] words, final int held) {
        final var found = Arrays.binarySearch(keys, 0, size, key);
        if (held > ARRAY && found < 0) {
            final var index = -(found + 1);
            insert(index, key);
            containers[index] = new Bitmap(words, held);
            cardinality += held;
            return;
        }
        for (var w = 0; w < WORDS; w++) {
            var word = words[w];
            while (word != 0) {
                add(key << 16 | (long) w << 6 | Long.numberOfTrailingZeros(word));
                word &= word - 1;
            }
        }
    }

    private void insert(final int index, final long key) {
        if (size == keys.length) {
            keys = Arrays.copyOf(keys, size * 2);
            containers = Arrays.copyOf(containers, size * 2);
        }
        System.arraycopy(keys, index, keys, index + 1, size - index);
        System.arraycopy(containers, index, containers, index + 1, size - index);
        keys[index] = key;
        containers[index] = new Array();
        size++;
    }

    /**
     * The bitmap in the portable 64-bit treemap form.
     *
     * @return the serialized bytes
     */
    public byte[] serialize() {
        var length = 8L;
        var buckets = 0L;
        for (var i = 0; i < size; i = next(i)) {
            final var end = next(i);
            length += 4 + 8 + 8L * (end - i);
            for (var j = i; j < end; j++) {
                length += containers[j].count > ARRAY ? WORDS * 8 : 2L * containers[j].count;
            }
            buckets++;
        }
        final var out = ByteBuffer.allocate(Math.toIntExact(length)).order(ByteOrder.LITTLE_ENDIAN);
        out.putLong(buckets);
        for (var i = 0; i < size; i = next(i)) {
            final var end = next(i);
            final var count = end - i;
            out.putInt((int) (keys[i] >>> 16));
            out.putInt(PLAIN);
            out.putInt(count);
            for (var j = i; j < end; j++) {
                out.putShort((short) keys[j]);
                out.putShort((short) (containers[j].count - 1));
            }
            // Offsets from the start of this 32-bit bitmap: the cookie and count, descriptors and offsets first.
            var offset = 8 + 8 * count;
            for (var j = i; j < end; j++) {
                out.putInt(offset);
                offset += containers[j].count > ARRAY ? WORDS * 8 : 2 * containers[j].count;
            }
            for (var j = i; j < end; j++) {
                containers[j].write(out);
            }
        }
        return out.array();
    }

    /**
     * The index of the first container past the 32-bit bucket of container {@code index}.
     */
    private int next(final int index) {
        final var bucket = keys[index] >>> 16;
        var end = index + 1;
        while (end < size && keys[end] >>> 16 == bucket) {
            end++;
        }
        return end;
    }

    /**
     * A decode failure, caught in {@link #decode} and returned as a CORRUPT Err; it never leaves this class.
     */
    private static final class Bad extends RuntimeException {

        private static final long serialVersionUID = 1L;

        Bad(final String message) {
            super(message, null, false, false);
        }
    }

    /**
     * A container of the 16-bit values of one window, ascending.
     */
    private abstract static sealed class Container permits Array, Bitmap {

        /**
         * How many values it holds.
         */
        int count;

        /**
         * Adds {@code low}, returning whether it was absent.
         */
        abstract boolean add(char low);

        /**
         * Whether it holds {@code low}.
         */
        abstract boolean contains(char low);

        /**
         * Writes its body in the portable form.
         */
        abstract void write(ByteBuffer out);

        /**
         * The estimated resident bytes of the container and its backing store.
         */
        abstract long bytes();
    }

    /**
     * At most 4,096 values, sorted, binary-searched.
     */
    private static final class Array extends Container {

        private char[] values = new char[4];

        @Override
        boolean add(final char low) {
            final var index = Arrays.binarySearch(values, 0, count, low);
            if (index >= 0) {
                return false;
            }
            final var at = -(index + 1);
            if (count == values.length) {
                values = Arrays.copyOf(values, count * 2);
            }
            System.arraycopy(values, at, values, at + 1, count - at);
            values[at] = low;
            count++;
            return true;
        }

        @Override
        boolean contains(final char low) {
            return Arrays.binarySearch(values, 0, count, low) >= 0;
        }

        @Override
        void write(final ByteBuffer out) {
            for (var i = 0; i < count; i++) {
                out.putChar(values[i]);
            }
        }

        @Override
        long bytes() {
            return 32L + 2L * values.length;
        }
    }

    /**
     * 65,536 bits in 1,024 words.
     */
    private static final class Bitmap extends Container {

        private final long[] words;

        /**
         * The words of a serialized container, holding {@code held} values.
         */
        Bitmap(final long[] words, final int held) {
            this.words = words;
            count = held;
        }

        Bitmap(final Array array) {
            words = new long[WORDS];
            for (var i = 0; i < array.count; i++) {
                final var low = array.values[i];
                words[low >>> 6] |= 1L << low;
            }
            count = array.count;
        }

        @Override
        boolean add(final char low) {
            final var mask = 1L << low;
            if ((words[low >>> 6] & mask) != 0) {
                return false;
            }
            words[low >>> 6] |= mask;
            count++;
            return true;
        }

        @Override
        boolean contains(final char low) {
            return (words[low >>> 6] & 1L << low) != 0;
        }

        @Override
        void write(final ByteBuffer out) {
            for (final var word : words) {
                out.putLong(word);
            }
        }

        @Override
        long bytes() {
            return 32L + 8L * WORDS;
        }
    }

    /**
     * The values in container order, each container ascending.
     */
    private final class Values implements PrimitiveIterator.OfLong {

        private int index;
        private int position;
        private long word;
        private int at = -1;

        Values() {
            advance();
        }

        @Override
        public boolean hasNext() {
            return index < size;
        }

        @Override
        public long nextLong() {
            if (index >= size) {
                throw new NoSuchElementException();
            }
            final var prefix = keys[index] << 16;
            final long value;
            if (containers[index] instanceof Array array) {
                value = prefix | array.values[position];
                position++;
            } else {
                final var bit = Long.numberOfTrailingZeros(word);
                value = prefix | (long) at << 6 | bit;
                word &= word - 1;
            }
            advance();
            return value;
        }

        /**
         * Moves to the next value held, or past the last container.
         */
        private void advance() {
            while (index < size) {
                switch (containers[index]) {
                    case Array array -> {
                        if (position < array.count) {
                            return;
                        }
                    }
                    case Bitmap bitmap -> {
                        while (word == 0 && at < WORDS - 1) {
                            at++;
                            word = bitmap.words[at];
                        }
                        if (word != 0) {
                            return;
                        }
                    }
                }
                index++;
                position = 0;
                word = 0;
                at = -1;
            }
        }
    }
}
