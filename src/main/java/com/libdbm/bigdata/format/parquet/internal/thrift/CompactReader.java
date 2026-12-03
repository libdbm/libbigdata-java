package com.libdbm.bigdata.format.parquet.internal.thrift;

import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.util.Varint;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * A Thrift compact protocol reader over a slice of a {@code byte[]}. Field headers carry 4-bit id deltas, booleans
 * carry their value in the field header,
 * integers are zigzag varints and lengths plain varints.
 *
 * <p>Every read stays inside the slice, and every declared length is checked against the bytes left before anything
 * is allocated or looped over: malformed input throws {@link Malformed} ({@code CORRUPT}), and nothing else.
 */
public final class CompactReader {

    /**
     * Bounds the recursion of {@link #skip}, so deeply nested input cannot overflow the stack.
     */
    private static final int DEPTH = 64;
    private static final String LABEL = "Thrift compact buffer";
    private static final String TRUNCATED = "Truncated Thrift compact buffer";

    private final byte[] bytes;
    private final int start;
    private final int limit;
    private final ArrayDeque<Integer> stack = new ArrayDeque<>();
    private int position;
    private int last;
    private Boolean pending;

    /**
     * A reader of all of {@code bytes}.
     *
     * @param bytes the input
     */
    public CompactReader(final byte[] bytes) {
        this(bytes, 0, bytes.length);
    }

    /**
     * A reader of the {@code length} bytes of {@code bytes} from {@code offset}.
     *
     * @param bytes  the buffer
     * @param offset the first byte of the slice
     * @param length the slice's length
     * @throws IndexOutOfBoundsException for a slice outside {@code bytes}, a programming error
     */
    public CompactReader(final byte[] bytes, final int offset, final int length) {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        this.bytes = bytes;
        this.start = offset;
        this.limit = offset + length;
        this.position = offset;
    }

    private static int type(final int code) {
        return switch (code & 0x0f) {
            case 0 -> TType.STOP;
            case Compact.TRUE, Compact.FALSE -> TType.BOOL;
            case Compact.BYTE -> TType.BYTE;
            case Compact.I16 -> TType.I16;
            case Compact.I32 -> TType.I32;
            case Compact.I64 -> TType.I64;
            case Compact.DOUBLE -> TType.DOUBLE;
            case Compact.BINARY -> TType.STRING;
            case Compact.LIST -> TType.LIST;
            case Compact.SET -> TType.SET;
            case Compact.MAP -> TType.MAP;
            case Compact.STRUCT -> TType.STRUCT;
            default -> throw Malformed.corrupt("Unknown compact type " + (code & 0x0f));
        };
    }

    /**
     * The bytes consumed so far: callers seek past page headers, which are not length-prefixed.
     *
     * @return the count of bytes read from the slice
     */
    public int consumed() {
        return position - start;
    }

    /**
     * Begin a struct: its field ids count from zero.
     */
    public void begin() {
        stack.push(last);
        last = 0;
    }

    /**
     * End a struct, restoring the enclosing struct's last field id.
     */
    public void end() {
        last = stack.pop();
    }

    /**
     * The next field header, or one of type {@link TType#STOP} after the last field.
     *
     * @return the header
     */
    public TField field() {
        final var header = next();
        if (header == TType.STOP) {
            return new TField(TType.STOP, 0);
        }
        final var delta = (header & 0xf0) >> 4;
        final var id = delta == 0 ? i16() : last + delta;
        final var code = header & 0x0f;
        if (code == Compact.TRUE || code == Compact.FALSE) {
            pending = code == Compact.TRUE;
        }
        last = id;
        return new TField(type(code), id);
    }

    /**
     * A list header.
     *
     * @return its element type and length
     */
    public TList list() {
        final var header = next();
        long length = (header >> 4) & 0x0f;
        if (length == 15) {
            length = varint();
        }
        return new TList(type(header & 0x0f), fits(length));
    }

    /**
     * A set header, written as a list header.
     *
     * @return its element type and length
     */
    public TList set() {
        return list();
    }

    /**
     * A map header.
     *
     * @return its key and value types and length
     */
    public TMap map() {
        final var length = varint();
        final var types = length == 0 ? 0 : next();
        return new TMap(type(types >> 4), type(types & 0x0f), fits(length));
    }

    /**
     * A list whose elements {@code element} reads, whatever element type its header declares.
     *
     * @param <T>     the element type
     * @param element reads one element
     * @return the elements, unmodifiable
     */
    public <T> List<T> list(final Function<CompactReader, T> element) {
        final var header = list();
        final var values = new ArrayList<T>();
        for (var i = 0; i < header.length(); i++) {
            values.add(element.apply(this));
        }
        return List.copyOf(values);
    }

    /**
     * A boolean: the value its field header carried, or the next byte inside a container.
     *
     * @return the value
     */
    public boolean bool() {
        final var value = pending;
        if (value != null) {
            pending = null;
            return value;
        }
        return next() == Compact.TRUE;
    }

    /**
     * A byte, unsigned.
     *
     * @return the byte, 0 to 255
     */
    public int i8() {
        return next();
    }

    /**
     * A 16-bit integer.
     *
     * @return the value
     */
    public int i16() {
        final var value = Varint.unzigzag(varint());
        if (value != (short) value) {
            throw Malformed.corrupt("Thrift i16 value out of range: " + value);
        }
        return (int) value;
    }

    /**
     * A 32-bit integer.
     *
     * @return the value
     */
    public int i32() {
        final var value = Varint.unzigzag(varint());
        if (value != (int) value) {
            throw Malformed.corrupt("Thrift i32 value out of range: " + value);
        }
        return (int) value;
    }

    /**
     * A 64-bit integer.
     *
     * @return the value
     */
    public long i64() {
        return Varint.unzigzag(varint());
    }

    /**
     * A 64-bit float, little-endian.
     *
     * @return the value
     */
    public double f64() {
        need(8);
        var bits = 0L;
        for (var i = 7; i >= 0; i--) {
            bits = (bits << 8) | (bytes[position + i] & 0xff);
        }
        position += 8;
        return Double.longBitsToDouble(bits);
    }

    /**
     * A UTF-8 string.
     *
     * @return the text
     */
    public String string() {
        final var length = varint();
        need(length);
        final var count = (int) length;
        try {
            final var text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes, position, count)).toString();
            position += count;
            return text;
        } catch (final CharacterCodingException error) {
            throw Malformed.corrupt("Invalid UTF-8 in a Thrift string");
        }
    }

    /**
     * Binary bytes.
     *
     * @return a copy of the bytes
     */
    public byte[] binary() {
        final var length = varint();
        need(length);
        final var out = Arrays.copyOfRange(bytes, position, position + (int) length);
        position += (int) length;
        return out;
    }

    /**
     * Read and discard a struct of no known fields, such as the empty {@code DateType}.
     */
    public void empty() {
        begin();
        for (var field = field(); field.type() != TType.STOP; field = field()) {
            skip(field.type());
        }
        end();
    }

    /**
     * Skip a value of {@code type}, such as a field this reader does not know.
     * Nesting deeper than 64 is corrupt.
     *
     * @param type the value's {@link TType}
     */
    public void skip(final int type) {
        skip(type, 0);
    }

    private void skip(final int type, final int depth) {
        if (depth > DEPTH) {
            throw Malformed.corrupt("Thrift nesting exceeds max depth " + DEPTH);
        }
        switch (type) {
            case TType.BOOL -> bool();
            case TType.BYTE -> i8();
            case TType.I16, TType.I32, TType.I64 -> varint();
            case TType.DOUBLE -> f64();
            case TType.STRING -> binary();
            case TType.STRUCT -> {
                begin();
                for (var field = field(); field.type() != TType.STOP; field = field()) {
                    skip(field.type(), depth + 1);
                }
                end();
            }
            case TType.LIST, TType.SET -> {
                final var header = list();
                for (var i = 0; i < header.length(); i++) {
                    skip(header.type(), depth + 1);
                }
            }
            case TType.MAP -> {
                final var header = map();
                for (var i = 0; i < header.length(); i++) {
                    skip(header.key(), depth + 1);
                    skip(header.value(), depth + 1);
                }
            }
            default -> throw Malformed.corrupt("Cannot skip unknown type " + type);
        }
    }

    private int next() {
        if (position >= limit) {
            throw Malformed.corrupt(TRUNCATED);
        }
        return bytes[position++] & 0xff;
    }

    private long varint() {
        final var read = Malformed.unwrap(Varint.read(bytes, position, limit, 10, LABEL));
        position = read.next();
        return read.value();
    }

    /**
     * Guard that {@code count} more bytes are inside the slice: no read past it, and no allocation it cannot fill.
     */
    private void need(final long count) {
        if (count < 0 || count > limit - position) {
            throw Malformed.corrupt(TRUNCATED);
        }
    }

    /**
     * {@code length}, a container's declared element count, when its elements can fit in the bytes left: every
     * element takes at least one byte, so a larger count is corrupt (and would otherwise drive a loop, or an
     * allocation, by a number the input chose).
     */
    private int fits(final long length) {
        final var left = limit - position;
        if (length < 0 || length > left) {
            throw Malformed.corrupt("Thrift container declares " + length + " elements but " + left
                    + " bytes remain");
        }
        return (int) length;
    }
}
