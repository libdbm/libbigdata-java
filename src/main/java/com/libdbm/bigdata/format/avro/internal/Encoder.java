package com.libdbm.bigdata.format.avro.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Type.Array;
import com.libdbm.bigdata.format.avro.internal.Type.Enumeration;
import com.libdbm.bigdata.format.avro.internal.Type.Fixed;
import com.libdbm.bigdata.format.avro.internal.Type.Mapping;
import com.libdbm.bigdata.format.avro.internal.Type.Primitive;
import com.libdbm.bigdata.format.avro.internal.Type.Reference;
import com.libdbm.bigdata.format.avro.internal.Type.Struct;
import com.libdbm.bigdata.format.avro.internal.Type.Union;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * The binary encoder of values under a schema, the mirror of {@link Decoder}. It holds
 * the encoding depth, reset at each top-level value and guarding every recursive descent. A value the schema cannot
 * hold throws an INVALID {@link Malformed}.
 *
 * <p>It takes the decoder's forms ({@code Integer}, {@code Long}, {@code Float}, {@code Double}, {@code byte[]},
 * {@code String}, {@code Instant} for dates and timestamps, {@code Duration} for times, core {@link Decimal} for
 * decimals, {@code Map}s for records and maps, {@code List}s for arrays) and the physical forms (an epoch-day number
 * for a date, {@code byte[]} or an unscaled {@code BigInteger} for a decimal); and
 * the wider Java forms: a {@code Long} within range for int, an {@code Integer} for long, a {@code Float} for double,
 * an {@code Integer} or {@code Long} for float or double (rounded to nearest, as SQL assigns an integer to a floating
 * type), a {@code Double} within the float range for float (rounded to nearest), a
 * {@code Decimal} of another scale rescaled when exact.
 */
public final class Encoder {

    /**
     * The decoder's depth: the nesting an encoded value may reach.
     */
    private static final int DEPTH = 100;

    private final Definition definition;
    private int depth;

    /**
     * An encoder of values of {@code definition}.
     *
     * @param definition the parsed schema
     */
    public Encoder(final Definition definition) {
        this.definition = definition;
    }

    // The physical value a logical type stores, from the decoder's form; any other value (a
    // physical form already, or a wrong type, which the caller rejects) passes through.
    private static Object physical(final Primitive primitive, final Object value) {
        final var logical = primitive.logical();
        if (value == null || logical == null) {
            return value;
        }
        try {
            return switch (logical) {
                case "date" -> value instanceof Instant at ? Conversions.days(at) : value;
                case "timestamp-millis",
                        "local-timestamp-millis" -> value instanceof Instant at ? at.toEpochMilli() : value;
                case "timestamp-micros",
                        "local-timestamp-micros" -> value instanceof Instant at ? Conversions.micros(at) : value;
                case "time-millis" -> value instanceof Duration time ? time.toMillis() : value;
                case "time-micros" -> value instanceof Duration time ? Conversions.micros(time) : value;
                case "decimal" -> decimal(value, primitive.precision(), primitive.scale(), null);
                case "uuid" -> value instanceof UUID uuid ? uuid.toString() : value;
                default -> value;
            };
        } catch (final ArithmeticException error) {
            throw Malformed.invalid("Avro " + logical + " value " + value + " is outside the range of a long");
        }
    }

    // A decimal's unscaled value, at the schema's scale (absent is 0), as big-endian two's complement: the fewest
    // bytes that hold it, or the fixed's width. A byte[] or any other value passes through. A value with more digits
    // than the precision is INVALID, as the reader would refuse it.
    private static Object decimal(final Object value, final Long precision, final Long scale, final Long width) {
        final var unscaled = switch (value) {
            case Decimal decimal -> Malformed.unwrap(Conversions.rescale(decimal.unscaled(), decimal.scale(),
                    scale == null ? 0 : scale.intValue()));
            case BigInteger integer -> integer;
            default -> null;
        };
        if (unscaled == null) {
            return value;
        }
        final var digits = precision == null ? Conversions.MAX_PRECISION : precision.intValue();
        if (unscaled.abs().compareTo(BigInteger.TEN.pow(digits)) >= 0) {
            throw Malformed.invalid("Decimal value " + unscaled + " (unscaled) has more than " + digits
                    + " digits, the column's precision");
        }
        return width == null ? unscaled.toByteArray() : Malformed.unwrap(Conversions.bytes(unscaled,
                width.intValue(), false));
    }

    // Whether a primitive with no logical type holds the physical value raw, with the lossless widenings.
    private static boolean plain(final String name, final Object raw) {
        return switch (name) {
            case "null" -> raw == null;
            case "boolean" -> raw instanceof Boolean;
            case "int" -> raw instanceof Integer || raw instanceof Long value && value == value.intValue();
            case "long" -> raw instanceof Integer || raw instanceof Long;
            // An integer is taken as SQL assigns one to REAL or DOUBLE PRECISION, rounded to nearest; a double
            // within the float range too. An infinity or NaN is within it.
            case "float" -> raw instanceof Float || raw instanceof Integer || raw instanceof Long
                    || raw instanceof Double number && !(Math.abs(number) > Float.MAX_VALUE && Double.isFinite(number));
            case "double" -> raw instanceof Double || raw instanceof Float || raw instanceof Integer
                    || raw instanceof Long;
            case "bytes" -> raw instanceof byte[];
            default -> raw instanceof String;
        };
    }

    private static void write(final String name, final Object raw, final Sink sink) {
        switch (name) {
            case "null" -> {
            }
            case "boolean" -> sink.writeBoolean((Boolean) raw);
            case "int", "long" -> sink.writeLong(((Number) raw).longValue());
            case "float" -> sink.writeFloat(((Number) raw).floatValue());
            case "double" -> sink.writeDouble(((Number) raw).doubleValue());
            case "bytes" -> sink.writeBytes((byte[]) raw);
            default -> sink.writeString((String) raw);
        }
    }

    private static Malformed wrong(final Type type, final Object value) {
        return Malformed.invalid("Avro " + describe(type) + " cannot encode " + name(value) + " (" + text(value) + ")");
    }

    // A type's name in a failure.
    private static String describe(final Type type) {
        return switch (type) {
            case Primitive primitive -> primitive.logical() == null ? primitive.name()
                    : primitive.name() + "/" + primitive.logical();
            case Fixed fixed -> "fixed(" + fixed.size() + ")";
            case Struct struct -> "record " + struct.name();
            case Enumeration _ -> "enum";
            case Array _ -> "array";
            case Mapping _ -> "map";
            case Reference reference -> reference.name();
            case Union _ -> "union";
        };
    }

    private static String name(final Object value) {
        return value == null ? "Null" : value.getClass().getSimpleName();
    }

    private static String text(final Object value) {
        return value instanceof byte[] bytes ? Arrays.toString(bytes) : String.valueOf(value);
    }

    /**
     * Append one top-level value, typically a record ({@code Map<String, ?>}).
     *
     * @param sink  the buffer to append to
     * @param value the value
     */
    public void encode(final Sink sink, final Object value) {
        depth = 0;
        encode(definition.root(), value, sink);
    }

    // Guards every recursive descent, so a value nested past what the decoder reads back fails instead of
    // overflowing the stack.
    private void encode(final Type type, final Object value, final Sink sink) {
        if (++depth > DEPTH) {
            throw Malformed.invalid("Avro encoding nesting exceeds depth " + DEPTH);
        }
        try {
            inner(type, value, sink);
        } finally {
            depth--;
        }
    }

    private void inner(final Type type, final Object value, final Sink sink) {
        switch (type) {
            case Primitive primitive -> {
                final var raw = physical(primitive, value);
                if (!plain(primitive.name(), raw)) {
                    throw wrong(type, value);
                }
                // A date, timestamp or time the reader would reject is INVALID.
                if (primitive.logical() != null && raw instanceof Number number
                        && !Decoder.representable(primitive.logical(), number.longValue())) {
                    throw Malformed.invalid(Decoder.outside(primitive.logical(), number.longValue()));
                }
                write(primitive.name(), raw, sink);
            }
            case Struct struct -> {
                if (!(value instanceof Map<?, ?> map)) {
                    throw wrong(type, value);
                }
                for (final var field : struct.fields()) {
                    final var item = map.get(field.name());
                    if (item == null && !nullable(field.type())) {
                        throw Malformed.invalid("Avro record " + struct.name() + " has no value for field "
                                + field.name());
                    }
                    encode(field.type(), item, sink);
                }
            }
            case Union union -> {
                final var branches = union.branches();
                // A Double takes a double branch where the union has one, so it never loses precision to a float
                // branch before it; otherwise the first branch that accepts it.
                var index = value instanceof Double ? branches.indexOf(new Primitive("double")) : -1;
                if (index < 0) {
                    index = 0;
                    while (index < branches.size() && !accepts(branches.get(index), value)) {
                        index++;
                    }
                }
                if (index == branches.size()) {
                    throw Malformed.invalid("No branch of union " + branches.stream().map(Encoder::describe).toList()
                            + " accepts " + name(value) + " (" + text(value) + ")");
                }
                sink.writeLong(index);
                encode(branches.get(index), value, sink);
            }
            case Array array -> {
                if (!(value instanceof List<?> list)) {
                    throw wrong(type, value);
                }
                if (!list.isEmpty()) {
                    sink.writeLong(list.size());
                    for (final var item : list) {
                        encode(array.items(), item, sink);
                    }
                }
                sink.writeLong(0);
            }
            case Mapping mapping -> {
                if (!(value instanceof Map<?, ?> map)) {
                    throw wrong(type, value);
                }
                if (!map.isEmpty()) {
                    sink.writeLong(map.size());
                    for (final var entry : map.entrySet()) {
                        if (!(entry.getKey() instanceof String key)) {
                            throw Malformed.invalid("Avro map key must be a String, not " + name(entry.getKey())
                                    + " (" + text(entry.getKey()) + ")");
                        }
                        sink.writeString(key);
                        encode(mapping.values(), entry.getValue(), sink);
                    }
                }
                sink.writeLong(0);
            }
            case Enumeration enumeration -> {
                if (!(value instanceof String text)) {
                    throw wrong(type, value);
                }
                final var symbol = enumeration.symbols().indexOf(text);
                if (symbol < 0) {
                    throw Malformed.invalid("Value \"" + text + "\" is not one of enum " + enumeration.symbols());
                }
                sink.writeLong(symbol);
            }
            case Fixed fixed -> {
                final var raw = "decimal".equals(fixed.logical()) ? decimal(value, fixed.precision(), fixed.scale(),
                        fixed.size()) : value instanceof UUID uuid ? Conversions.bytes(uuid) : value;
                if (!(raw instanceof byte[] bytes)) {
                    throw wrong(type, value);
                }
                if (bytes.length != fixed.size()) {
                    throw Malformed.invalid("Avro " + describe(type) + " value has " + bytes.length
                            + " bytes, expected " + fixed.size());
                }
                sink.writeFixed(bytes);
            }
            case Reference reference -> encode(resolve(reference), value, sink);
        }
    }

    // Whether a union branch takes the value, by its Java type. A logical branch matches the form the decoder gives
    // (and, for times, decimals, uuid and unknown types, the physical form).
    private boolean accepts(final Type type, final Object value) {
        return switch (type) {
            case Primitive primitive when !"null".equals(primitive.name())
                    && primitive.logical() != null -> switch (primitive.logical()) {
                        case "date", "timestamp-millis", "timestamp-micros", "local-timestamp-millis",
                                "local-timestamp-micros" -> value instanceof Instant;
                        case "time-millis",
                                "time-micros" -> value instanceof Duration || plain(primitive.name(), value);
                        case "decimal" -> value instanceof Decimal || value instanceof BigInteger
                                || plain(primitive.name(), value);
                        case "uuid" -> value instanceof UUID || plain(primitive.name(), value);
                        default -> plain(primitive.name(), value);
                    };
            case Primitive primitive -> plain(primitive.name(), value);
            case Enumeration _ -> value instanceof String;
            case Fixed fixed -> value instanceof byte[]
                    || "decimal".equals(fixed.logical()) && (value instanceof Decimal || value instanceof BigInteger)
                    || "uuid".equals(fixed.logical()) && value instanceof UUID;
            case Array _ -> value instanceof List;
            case Mapping _ -> value instanceof Map;
            case Struct _ -> value instanceof Map;
            case Reference reference -> accepts(resolve(reference), value);
            case Union _ -> false; // Avro forbids directly nested unions
        };
    }

    // Whether a record field of this type may be absent: it holds null, directly or through a union branch.
    private boolean nullable(final Type type) {
        return type instanceof Union(List<Type> branches) ? branches.stream().anyMatch(branch -> accepts(branch, null))
                : accepts(type, null);
    }

    private Type resolve(final Reference reference) {
        final var resolved = definition.named().get(reference.name());
        if (resolved == null) {
            throw Malformed.invalid("unknown Avro type " + reference.name());
        }
        return resolved;
    }
}
