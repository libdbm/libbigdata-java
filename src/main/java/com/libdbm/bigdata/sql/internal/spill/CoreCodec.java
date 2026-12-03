package com.libdbm.bigdata.sql.internal.spill;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Interval;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.internal.Access;
import com.libdbm.bigdata.core.internal.Internals;
import com.libdbm.bigdata.sql.internal.Batch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Array;
import java.math.BigInteger;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * The spill format of the core columns' own buffers. A file is an 8-byte header followed by one frame per batch: the
 * frame's length, then its rows, its column count and each column. A column is its kind, its type, its name and its
 * size, then its null bitmap and its buffers as the core holds them (the integers or floats at their width, the
 * offsets and UTF-8 bytes of strings, the bits of booleans), or, for a column of boxed values (decimals, binary,
 * dates, timestamps, times, intervals and nested values), each value tagged with its Java type. Integers are
 * big-endian.
 *
 * <p>The batches' schema is not written: the run that wrote the file keeps it and gives it to the reader, so field
 * names, qualifiers, precision, scale, children, nullability and metadata come back exactly. Each column's own name,
 * type and nullability are written, so the columns come back exactly too.
 */
public final class CoreCodec implements Codec {

    private static final Logger LOGGER = LoggerFactory.getLogger(CoreCodec.class);

    private static final byte[] HEADER = "LBSPILL1".getBytes(StandardCharsets.US_ASCII);

    // The kinds of column.
    private static final byte INTEGERS = 0;
    private static final byte FLOATS = 1;
    private static final byte STRINGS = 2;
    private static final byte BOOLEANS = 3;
    private static final byte VALUES = 4;
    // A date, timestamp, time or decimal held as integers stays so: boxed, it would read back off the typed paths.
    private static final byte PRIMITIVES = 5;

    // The tags of a boxed value.
    private static final byte NULL = 0;
    private static final byte BOOLEAN = 1;
    private static final byte LONG = 2;
    private static final byte INT = 3;
    private static final byte SHORT = 4;
    private static final byte BYTE = 5;
    private static final byte DOUBLE = 6;
    private static final byte FLOAT = 7;
    private static final byte STRING = 8;
    private static final byte BYTES = 9;
    private static final byte INTEGER = 10;
    private static final byte DECIMAL = 11;
    private static final byte INSTANT = 12;
    private static final byte DURATION = 13;
    private static final byte LIST = 14;
    private static final byte MAP = 15;
    private static final byte INTERVAL = 16;
    // A UUID: its two halves.
    private static final byte UNIQUE = 17;

    // The bytes of frames a writer holds before it writes them.
    private static final int FLUSH = 1 << 20;

    // The largest run read in one read, unreserved: a batch's bound (Spill.BYTES), so a reader holds about what it
    // holds decoding one batch.
    private static final long WHOLE = 1L << 20;

    // The largest frame a heap buffer holds.
    private static final long LIMIT = Integer.MAX_VALUE - 16;

    private static final DataType[] TYPES = DataType.values();

    /**
     * The codec; it holds no state.
     */
    public CoreCodec() {
    }

    private static Refusal corrupt(final Path path, final String reason) {
        return new Refusal(new ErrorDetails(Kind.CORRUPT, "Spill file \"" + path + "\" is corrupt: " + reason));
    }

    @Override
    public String extension() {
        return ".columns";
    }

    @Override
    public Result<Writer, ErrorDetails> writer(final Path path) {
        try {
            return Result.ok(new FileWriter(path, FileChannel.open(path, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE)));
        } catch (final IOException error) {
            return Result.fail(Kind.IO, "Failed to create spill file \"" + path + "\": " + error, error);
        }
    }

    @Override
    public Result<Reader, ErrorDetails> reader(final Path path, final Schema schema, final long bytes) {
        try {
            return Result.ok(new FileReader(path, schema, bytes, FileChannel.open(path, StandardOpenOption.READ)));
        } catch (final IOException error) {
            return Result.fail(Kind.IO, "Failed to open spill file \"" + path + "\": " + error, error);
        }
    }

    /**
     * A failure found while encoding or decoding a frame, turned into an Err where the frame is written or read.
     */
    private static final class Refusal extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final transient ErrorDetails details;

        private Refusal(final ErrorDetails details) {
            super(details.message(), null, false, false);
            this.details = details;
        }
    }

    /**
     * Appends frames to a file.
     */
    private static final class FileWriter implements Writer {

        private final Path path;
        private final FileChannel channel;
        private final Output output = new Output();
        private final Access access = Internals.access();
        private boolean started;
        private boolean closed;

        private FileWriter(final Path path, final FileChannel channel) {
            this.path = path;
            this.channel = channel;
        }

        @Override
        public Result<Long, ErrorDetails> write(final Batch batch) {
            if (closed) {
                throw new IllegalStateException("Spill file \"" + path + "\" is closed");
            }
            // Frames are held in the buffer and written a megabyte at a time.
            final var from = output.position();
            try {
                if (!started) {
                    output.bytes(HEADER, HEADER.length);
                }
                final var start = output.position();
                output.integer(0);
                output.integer(batch.rows());
                output.integer(batch.columns().size());
                for (final var column : batch.columns()) {
                    column(column);
                }
                output.length(start);
                final var size = (long) output.position() - from;
                started = true;
                if (output.position() >= FLUSH) {
                    write();
                }
                return Result.ok(size);
            } catch (final Refusal refusal) {
                output.rewind(from);
                return Result.err(refusal.details);
            } catch (final IOException error) {
                return Result.fail(Kind.IO, "Failed to write spill file \"" + path + "\": " + error, error);
            }
        }

        @Override
        public Result<Void, ErrorDetails> flush() {
            try {
                write();
                return Result.ok(null);
            } catch (final IOException error) {
                return Result.fail(Kind.IO, "Failed to write spill file \"" + path + "\": " + error, error);
            }
        }

        /**
         * Write the buffer's frames to the file and empty it.
         */
        private void write() throws IOException {
            final var buffer = output.flip();
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            output.reset();
        }

        private void column(final Column column) {
            final var size = column.size();
            final var kind = switch (column) {
                case IntegerColumn _ -> INTEGERS;
                case FloatColumn _ -> FLOATS;
                case StringColumn _ -> STRINGS;
                case BoolColumn _ -> BOOLEANS;
                default -> access.primitive(column) ? PRIMITIVES : VALUES;
            };
            output.octet(kind);
            output.octet(column.type().ordinal());
            output.text(column.name());
            output.integer(size);
            if (kind == VALUES) {
                output.octet(column.nullable() ? 1 : 0);
                for (var i = 0; i < size; i++) {
                    value(column.value(i));
                }
                return;
            }
            // From the column's first row: a slice's own range.
            final var bitmap = access.aligned(column);
            final var bits = (size + 7) >> 3;
            // A primitive column is nullable exactly when it has a bitmap, so the bitmap carries its nullability.
            if (bitmap != null) {
                output.octet(1);
                output.bytes(bitmap, bits);
            } else {
                output.octet(0);
            }
            switch (column) {
                case StringColumn strings -> {
                    // A view's offsets point into its parent's bytes: written from 0, with its bytes alone.
                    final var offsets = access.offsets(strings);
                    final var base = offsets[0];
                    if (base == 0) {
                        output.array(offsets);
                    } else {
                        for (var i = 0; i <= size; i++) {
                            output.integer(offsets[i] - base);
                        }
                    }
                    output.integer(offsets[size] - base);
                    output.part((byte[]) access.buffer(strings), base, offsets[size] - base);
                }
                case BoolColumn booleans -> output.bytes((byte[]) access.range(booleans), bits);
                default -> output.array(access.buffer(column), access.start(column), size);
            }
        }

        private void value(final Object value) {
            switch (value) {
                case null -> output.octet(NULL);
                case Boolean flag -> {
                    output.octet(BOOLEAN);
                    output.octet(flag ? 1 : 0);
                }
                case Long number -> {
                    output.octet(LONG);
                    output.wide(number);
                }
                case Integer number -> {
                    output.octet(INT);
                    output.integer(number);
                }
                case Short number -> {
                    output.octet(SHORT);
                    output.integer(number);
                }
                case Byte number -> {
                    output.octet(BYTE);
                    output.octet(number);
                }
                case Double number -> {
                    output.octet(DOUBLE);
                    output.wide(Double.doubleToRawLongBits(number));
                }
                case Float number -> {
                    output.octet(FLOAT);
                    output.integer(Float.floatToRawIntBits(number));
                }
                case String text -> {
                    output.octet(STRING);
                    output.text(text);
                }
                case byte[] bytes -> {
                    output.octet(BYTES);
                    output.integer(bytes.length);
                    output.bytes(bytes, bytes.length);
                }
                case BigInteger number -> {
                    output.octet(INTEGER);
                    integer(number);
                }
                case Decimal decimal -> {
                    output.octet(DECIMAL);
                    integer(decimal.unscaled());
                    output.integer(decimal.scale());
                }
                case Instant instant -> {
                    output.octet(INSTANT);
                    output.wide(instant.getEpochSecond());
                    output.integer(instant.getNano());
                }
                case Duration duration -> {
                    output.octet(DURATION);
                    output.wide(duration.getSeconds());
                    output.integer(duration.getNano());
                }
                case List<?> list -> {
                    output.octet(LIST);
                    output.integer(list.size());
                    for (final var element : list) {
                        value(element);
                    }
                }
                case UUID uuid -> {
                    output.octet(UNIQUE);
                    output.wide(uuid.getMostSignificantBits());
                    output.wide(uuid.getLeastSignificantBits());
                }
                case Interval span -> {
                    output.octet(INTERVAL);
                    output.integer(span.months());
                    output.integer(span.days());
                    output.wide(span.micros());
                }
                case Map<?, ?> map -> {
                    output.octet(MAP);
                    output.integer(map.size());
                    for (final var entry : map.entrySet()) {
                        value(entry.getKey());
                        value(entry.getValue());
                    }
                }
                default -> throw new Refusal(new ErrorDetails(Kind.UNSUPPORTED,
                        "A spilled column cannot hold a value of type " + value.getClass().getName()));
            }
        }

        private void integer(final BigInteger number) {
            final var bytes = number.toByteArray();
            output.integer(bytes.length);
            output.bytes(bytes, bytes.length);
        }

        @Override
        public Result<Void, ErrorDetails> finish() {
            if (closed) {
                return Result.ok(null);
            }
            closed = true;
            try (channel) {
                write();
                return Result.ok(null);
            } catch (final IOException error) {
                return Result.fail(Kind.IO, "Failed to finish spill file \"" + path + "\": " + error, error);
            }
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            try {
                channel.close();
            } catch (final IOException error) {
                LOGGER.debug("Failed to close spill file {}", path, error);
            }
        }

        /**
         * A growable heap buffer a frame is encoded into, kept between frames.
         */
        private final class Output {

            private ByteBuffer buffer = ByteBuffer.allocate(1 << 16);

            void reset() {
                buffer.clear();
            }

            int position() {
                return buffer.position();
            }

            ByteBuffer flip() {
                return buffer.flip();
            }

            /**
             * Back to {@code at}, dropping what was encoded after it.
             */
            void rewind(final int at) {
                buffer.position(at);
            }

            /**
             * Write at {@code at} the length of the frame that follows it, which ends here.
             */
            void length(final int at) {
                buffer.putInt(at, buffer.position() - at - Integer.BYTES);
            }

            private ByteBuffer room(final long bytes) {
                if (bytes > buffer.remaining()) {
                    final var needed = buffer.position() + bytes;
                    if (needed > LIMIT) {
                        throw new Refusal(new ErrorDetails(Kind.LIMIT, "A spilled batch for \"" + path
                                + "\" needs more than " + LIMIT + " bytes"));
                    }
                    final var grown = ByteBuffer.allocate((int) Math.min(LIMIT,
                            Math.max(needed, 2L * buffer.capacity())));
                    grown.put(buffer.flip());
                    buffer = grown;
                }
                return buffer;
            }

            void octet(final int value) {
                room(1).put((byte) value);
            }

            void integer(final int value) {
                room(Integer.BYTES).putInt(value);
            }

            void wide(final long value) {
                room(Long.BYTES).putLong(value);
            }

            void bytes(final byte[] bytes, final int length) {
                room(length).put(bytes, 0, length);
            }

            /**
             * {@code length} bytes of {@code bytes} from {@code from}.
             */
            void part(final byte[] bytes, final int from, final int length) {
                room(length).put(bytes, from, length);
            }

            void text(final String text) {
                final var bytes = text.getBytes(StandardCharsets.UTF_8);
                integer(bytes.length);
                bytes(bytes, bytes.length);
            }

            /**
             * A primitive array, whole, at its width.
             */
            void array(final Object data) {
                array(data, 0, Array.getLength(data));
            }

            /**
             * {@code count} values of a primitive array from {@code from}, at its width.
             */
            void array(final Object data, final int from, final int count) {
                final var at = buffer.position();
                switch (data) {
                    case byte[] values -> room(count).put(values, from, count);
                    case short[] values -> {
                        room((long) Short.BYTES * count).asShortBuffer().put(values, from, count);
                        buffer.position(at + Short.BYTES * count);
                    }
                    case int[] values -> {
                        room((long) Integer.BYTES * count).asIntBuffer().put(values, from, count);
                        buffer.position(at + Integer.BYTES * count);
                    }
                    case long[] values -> {
                        room((long) Long.BYTES * count).asLongBuffer().put(values, from, count);
                        buffer.position(at + Long.BYTES * count);
                    }
                    case float[] values -> {
                        room((long) Float.BYTES * count).asFloatBuffer().put(values, from, count);
                        buffer.position(at + Float.BYTES * count);
                    }
                    case double[] values -> {
                        room((long) Double.BYTES * count).asDoubleBuffer().put(values, from, count);
                        buffer.position(at + Double.BYTES * count);
                    }
                    default -> throw new IllegalStateException("Not a primitive buffer: " + data.getClass());
                }
            }
        }
    }

    /**
     * Reads a file's frames one at a time.
     */
    private static final class FileReader implements Reader {

        private final Path path;
        private final Schema schema;
        // The bytes the writer wrote: the run ends where they end, and nowhere else.
        private final long bytes;
        private final FileChannel channel;
        private final Access access = Internals.access();
        // A run of at most WHOLE bytes, read in one read.
        private ByteBuffer whole;
        // The file's length when the run was opened.
        private long size;
        private boolean started;
        private boolean closed;

        private FileReader(final Path path, final Schema schema, final long bytes, final FileChannel channel) {
            this.path = path;
            this.schema = schema;
            this.bytes = bytes;
            this.channel = channel;
        }

        @Override
        public Result<Optional<Batch>, ErrorDetails> next() {
            if (closed) {
                return Result.ok(Optional.empty());
            }
            try {
                if (!started) {
                    size = channel.size();
                    if (bytes <= WHOLE) {
                        final var run = ByteBuffer.allocate((int) Math.min(size, bytes));
                        fill(run);
                        whole = run.flip();
                    }
                    final var header = ByteBuffer.allocate(HEADER.length);
                    if (fill(header) < HEADER.length || !Arrays.equals(header.array(), HEADER)) {
                        throw corrupt(path, "it has no spill header");
                    }
                    started = true;
                }
                final var at = position();
                if (at == bytes) {
                    if (size > bytes) {
                        throw corrupt(path, "it runs " + (size - bytes) + " bytes past the " + bytes + " written");
                    }
                    release();
                    return Result.ok(Optional.empty());
                }
                final var head = ByteBuffer.allocate(Integer.BYTES);
                final var read = fill(head);
                if (read == 0) {
                    throw corrupt(path, "it ends after " + at + " of the " + bytes + " bytes written");
                }
                if (read < Integer.BYTES) {
                    throw corrupt(path, "it ends inside a batch's length");
                }
                final var length = head.getInt(0);
                if (length < 0 || length > size - position()) {
                    throw corrupt(path, "a batch of " + length + " bytes runs past the end of the file");
                }
                final var frame = ByteBuffer.allocate(length);
                if (fill(frame) < length) {
                    throw corrupt(path, "it ends inside a batch");
                }
                frame.flip();
                final var batch = batch(frame);
                if (frame.hasRemaining()) {
                    throw corrupt(path, "a batch has " + frame.remaining() + " bytes past its columns");
                }
                return Result.ok(Optional.of(batch));
            } catch (final Refusal refusal) {
                return Result.err(refusal.details);
            } catch (final BufferUnderflowException | IllegalArgumentException | IndexOutOfBoundsException
                    | NegativeArraySizeException | DateTimeException | ArithmeticException error) {
                return Result.fail(Kind.CORRUPT, "Spill file \"" + path + "\" is corrupt: a batch is damaged ("
                        + error + ")", error);
            } catch (final IOException error) {
                return Result.fail(Kind.IO, "Failed to read spill file \"" + path + "\": " + error, error);
            }
        }

        /**
         * The offset in the file of the next byte to read.
         */
        private long position() throws IOException {
            return whole != null ? whole.position() : channel.position();
        }

        /**
         * The run read whole let go once its batches are read.
         */
        private void release() {
            whole = null;
        }

        /**
         * Read into {@code buffer} until it is full or the run ends; the bytes read.
         */
        private int fill(final ByteBuffer buffer) throws IOException {
            if (whole != null) {
                final var count = Math.min(buffer.remaining(), whole.remaining());
                buffer.put(buffer.position(), whole, whole.position(), count);
                buffer.position(buffer.position() + count);
                whole.position(whole.position() + count);
                return count;
            }
            var total = 0;
            while (buffer.hasRemaining()) {
                final var count = channel.read(buffer);
                if (count < 0) {
                    break;
                }
                total += count;
            }
            return total;
        }

        private Batch batch(final ByteBuffer frame) {
            final var rows = frame.getInt();
            final var width = frame.getInt();
            if (width != schema.size()) {
                throw corrupt(path, "a batch has " + width + " columns where its schema has " + schema.size());
            }
            final var columns = new ArrayList<Column>(width);
            for (var i = 0; i < width; i++) {
                final var column = column(frame);
                if (column.size() != rows) {
                    throw corrupt(path, "a batch of " + rows + " rows has a column of " + column.size());
                }
                columns.add(column);
            }
            return new Batch(columns, schema, rows);
        }

        private Column column(final ByteBuffer frame) {
            final var kind = frame.get();
            final var type = TYPES[frame.get() & 0xff];
            final var name = text(frame);
            final var size = frame.getInt();
            if (size < 0) {
                throw corrupt(path, "a column of " + size + " rows");
            }
            if (kind == VALUES) {
                final var nullable = frame.get() != 0;
                final var values = new ArrayList<Object>(Math.min(size, frame.remaining()));
                for (var i = 0; i < size; i++) {
                    values.add(value(frame));
                }
                final var column = ListColumn.of(name, type, values, nullable);
                if (!(column instanceof Ok<ListColumn, ErrorDetails>(var value))) {
                    throw corrupt(path, column.error().message());
                }
                return value;
            }
            final var bits = (size + 7) >> 3;
            final var bitmap = frame.get() != 0 ? take(frame, bits) : null;
            return switch (kind) {
                case INTEGERS -> access.integers(name, type, array(frame, type, size), bitmap);
                case FLOATS -> access.floats(name, type, array(frame, type, size), bitmap);
                case STRINGS -> {
                    final var offsets = new int[size + 1];
                    room(frame, (long) Integer.BYTES * offsets.length);
                    frame.asIntBuffer().get(offsets);
                    frame.position(frame.position() + Integer.BYTES * offsets.length);
                    yield access.strings(name, offsets, take(frame, frame.getInt()), bitmap);
                }
                case BOOLEANS -> access.booleans(name, size, take(frame, bits), bitmap);
                case PRIMITIVES -> access.primitives(name, type, (long[]) array(frame, DataType.INT64, size), bitmap);
                default -> throw corrupt(path, "a column of unknown kind " + kind);
            };
        }

        /**
         * The primitive buffer of {@code size} values of {@code type}.
         */
        private Object array(final ByteBuffer frame, final DataType type, final int size) {
            room(frame, (long) Math.max(type.size(), 1) * size);
            final var at = frame.position();
            final var data = switch (type) {
                case INT8 -> take(frame, size);
                case INT16 -> {
                    final var values = new short[size];
                    frame.asShortBuffer().get(values);
                    yield values;
                }
                case INT32 -> {
                    final var values = new int[size];
                    frame.asIntBuffer().get(values);
                    yield values;
                }
                case INT64 -> {
                    final var values = new long[size];
                    frame.asLongBuffer().get(values);
                    yield values;
                }
                case FLOAT32 -> {
                    final var values = new float[size];
                    frame.asFloatBuffer().get(values);
                    yield values;
                }
                case FLOAT64 -> {
                    final var values = new double[size];
                    frame.asDoubleBuffer().get(values);
                    yield values;
                }
                default -> throw corrupt(path, "a primitive column of type " + type);
            };
            frame.position(at + type.size() * size);
            return data;
        }

        private Object value(final ByteBuffer frame) {
            final var tag = frame.get();
            return switch (tag) {
                case NULL -> null;
                case BOOLEAN -> frame.get() != 0;
                case LONG -> frame.getLong();
                case INT -> frame.getInt();
                case SHORT -> (short) frame.getInt();
                case BYTE -> frame.get();
                case DOUBLE -> Double.longBitsToDouble(frame.getLong());
                case FLOAT -> Float.intBitsToFloat(frame.getInt());
                case STRING -> text(frame);
                case BYTES -> take(frame, frame.getInt());
                case INTEGER -> integer(frame);
                case DECIMAL -> new Decimal(integer(frame), frame.getInt());
                case INSTANT -> Instant.ofEpochSecond(frame.getLong(), frame.getInt());
                case DURATION -> Duration.ofSeconds(frame.getLong(), frame.getInt());
                case INTERVAL -> new Interval(frame.getInt(), frame.getInt(), frame.getLong());
                case UNIQUE -> new UUID(frame.getLong(), frame.getLong());
                case LIST -> {
                    final var size = count(frame);
                    final var list = new ArrayList<Object>(size);
                    for (var i = 0; i < size; i++) {
                        list.add(value(frame));
                    }
                    yield Collections.unmodifiableList(list);
                }
                case MAP -> {
                    final var size = count(frame);
                    final var map = new LinkedHashMap<Object, Object>();
                    for (var i = 0; i < size; i++) {
                        map.put(value(frame), value(frame));
                    }
                    yield Collections.unmodifiableMap(map);
                }
                default -> throw corrupt(path, "a value of unknown tag " + tag);
            };
        }

        private BigInteger integer(final ByteBuffer frame) {
            return new BigInteger(take(frame, frame.getInt()));
        }

        private String text(final ByteBuffer frame) {
            return new String(take(frame, frame.getInt()), StandardCharsets.UTF_8);
        }

        /**
         * A count of values, each at least a byte, so a damaged count cannot allocate past the frame.
         */
        private int count(final ByteBuffer frame) {
            final var size = frame.getInt();
            room(frame, size);
            return size;
        }

        /**
         * The next {@code length} bytes.
         */
        private byte[] take(final ByteBuffer frame, final int length) {
            room(frame, length);
            final var bytes = new byte[length];
            frame.get(bytes);
            return bytes;
        }

        /**
         * Check {@code bytes} remain, before allocating for them.
         */
        private void room(final ByteBuffer frame, final long bytes) {
            if (bytes < 0 || bytes > frame.remaining()) {
                throw new BufferUnderflowException();
            }
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            release();
            try {
                channel.close();
            } catch (final IOException error) {
                LOGGER.debug("Failed to close spill file {}", path, error);
            }
        }
    }
}
