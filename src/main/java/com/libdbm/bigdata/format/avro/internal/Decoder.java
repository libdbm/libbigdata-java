package com.libdbm.bigdata.format.avro.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Type.Array;
import com.libdbm.bigdata.format.avro.internal.Type.Enumeration;
import com.libdbm.bigdata.format.avro.internal.Type.Fixed;
import com.libdbm.bigdata.format.avro.internal.Type.Mapping;
import com.libdbm.bigdata.format.avro.internal.Type.Primitive;
import com.libdbm.bigdata.format.avro.internal.Type.Reference;
import com.libdbm.bigdata.format.avro.internal.Type.Struct;
import com.libdbm.bigdata.format.avro.internal.Type.Union;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.Supplier;

import static com.libdbm.bigdata.core.internal.Calendar.DAY;

/**
 * The binary decoder of one read, with the state of that read. It holds
 * the value budget, charged by every array and map block before it expands and never reset across the records of the
 * read, and the decoding depth, reset at each top-level value and guarding every recursive descent. Bad data throws a
 * CORRUPT {@link Malformed}.
 *
 * <p>Values take the forms of the spec: {@code Integer} for int, {@code Float} for float, {@code byte[]} for bytes
 * and fixed, {@code Instant} for dates and timestamps, {@code Duration} for times, core {@link Decimal} for decimals,
 * unmodifiable {@code LinkedHashMap}s for records and maps and unmodifiable lists for arrays.
 */
public final class Decoder {

    /**
     * The nesting a decoded value may reach.
     */
    private static final int DEPTH = 100;

    /**
     * The range a date or timestamp may hold, in microseconds either side of the epoch.
     */
    private static final long RANGE = Limits.RANGE;

    private final Definition definition;
    private long remaining = Limits.ROWS;
    private int depth;

    /**
     * A decoder of values of {@code definition}, with a fresh value budget.
     *
     * @param definition the parsed schema
     */
    public Decoder(final Definition definition) {
        this.definition = definition;
    }

    // A primitive's physical value; a name that is no primitive (one with a logical type) reads as a string.
    private static Object raw(final String name, final Cursor cursor) {
        return switch (name) {
            case "null" -> null;
            case "boolean" -> cursor.readBoolean();
            case "int" -> {
                final var value = cursor.readLong();
                if (value != (int) value) {
                    throw Malformed.corrupt("Avro int value " + value + " is outside the int range");
                }
                yield (int) value;
            }
            case "long" -> cursor.readLong();
            case "float" -> cursor.readFloat();
            case "double" -> cursor.readDouble();
            case "bytes" -> cursor.readBytes();
            default -> cursor.readString();
        };
    }

    // A scalar logical type applied to a physical value; unknown types leave it as is. A uuid's text that is not a
    // UUID is CORRUPT.
    private static Object logical(final Primitive primitive, final Object raw) {
        final var logical = primitive.logical();
        if (raw == null || logical == null) {
            return raw;
        }
        return switch (logical) {
            case "date" -> Conversions.date(within(primitive, raw));
            case "timestamp-millis", "local-timestamp-millis" -> Conversions.millis(within(primitive, raw));
            case "timestamp-micros", "local-timestamp-micros" -> Conversions.timestamp(within(primitive, raw));
            case "time-millis" -> Conversions.time(within(primitive, raw) * 1000);
            case "time-micros" -> Conversions.time(within(primitive, raw));
            case "decimal" -> raw instanceof byte[] bytes ? decimal(bytes, primitive.precision(), primitive.scale())
                    : raw;
            case "uuid" -> raw instanceof String text ? Conversions.uuid(text).orElseThrow(() -> Malformed.corrupt(
                    "Avro uuid value \"" + text + "\" is not a UUID")) : raw;
            default -> raw;
        };
    }

    // The integer under a date, timestamp or time, CORRUPT for any other physical type.
    private static long integral(final Primitive primitive, final Object raw) {
        return switch (raw) {
            case Integer value -> value;
            case Long value -> value;
            default -> throw Malformed.corrupt("Avro " + primitive.logical() + " value is a " + primitive.name()
                    + ", expected an int or long");
        };
    }

    // The integer under a date, timestamp or time, checked to be one the reader takes.
    private static long within(final Primitive primitive, final Object raw) {
        final var value = integral(primitive, raw);
        if (!representable(primitive.logical(), value)) {
            throw Malformed.corrupt(outside(primitive.logical(), value));
        }
        return value;
    }

    /**
     * Whether a date, timestamp or time value reads back: a date or timestamp within the range of
     * {@code RANGE}, a time within a day. Any other logical type is
     * representable.
     *
     * @param logical the logical type
     * @param value   the physical value
     * @return whether the decoder accepts it
     */
    static boolean representable(final String logical, final long value) {
        return switch (logical) {
            case "date" -> value >= -RANGE / DAY && value <= RANGE / DAY;
            case "timestamp-millis", "local-timestamp-millis" -> value >= -RANGE / 1000 && value <= RANGE / 1000;
            case "timestamp-micros", "local-timestamp-micros" -> value >= -RANGE && value <= RANGE;
            case "time-millis" -> Calendar.daytime(Conversions.time(value * 1000));
            case "time-micros" -> Calendar.daytime(Conversions.time(value));
            default -> true;
        };
    }

    /**
     * Why a value is not {@link #representable}.
     *
     * @param logical the logical type
     * @param value   the physical value
     * @return the failure's message
     */
    static String outside(final String logical, final long value) {
        return "Avro " + logical + " value " + value + (logical.startsWith("time-") ? " is outside a day"
                : " is outside the supported date range");
    }

    // Unscaled big-endian two's complement with the schema's scale, already checked by the parser (absent is 0),
    // bounded by the precision: CORRUPT past it.
    private static Decimal decimal(final byte[] bytes, final Long precision, final Long scale) {
        final var unscaled = Malformed.unwrap(Conversions.unscaled(bytes,
                precision == null ? Conversions.MAX_PRECISION : precision.intValue()));
        return new Decimal(unscaled, scale == null ? 0 : scale.intValue());
    }

    /**
     * Renew the value budget: a container read gives each block a budget of its own, so a file's collections may hold
     * more than {@link Limits#ROWS} items in all while each block, held in memory at once, stays within it.
     */
    public void renew() {
        remaining = Limits.ROWS;
    }

    /**
     * One top-level value, typically a record. Resets the depth only: the value budget carries across the values of
     * the read.
     *
     * @param cursor the data, positioned at the value
     * @return the decoded value
     */
    public Object decode(final Cursor cursor) {
        depth = 0;
        return decode(definition.root(), cursor);
    }

    /**
     * One record of the root record: each field's value is added to the list at the
     * field's place in {@code places}, and a field whose place is null is skipped: read past under the depth and the
     * value budget, its union branches and enum indexes checked, with no value built and no string decoded.
     * No map is built for the record.
     *
     * @param cursor the data, positioned at the record
     * @param places a list or null for each field of the root record, in its order
     */
    public void into(final Cursor cursor, final List<List<Object>> places) {
        // As within the root record when decode reads its fields.
        depth = 1;
        final var fields = ((Struct) definition.root()).fields();
        for (var index = 0; index < fields.size(); index++) {
            final var place = places.get(index);
            if (place == null) {
                skip(fields.get(index).type(), cursor);
            } else {
                place.add(decode(fields.get(index).type(), cursor));
            }
        }
    }

    // Reads past a value of type as inner reads it, under the same depth guard, budget and range checks, building none.
    private void skip(final Type type, final Cursor cursor) {
        if (++depth > DEPTH) {
            throw Malformed.corrupt("Avro decoding nesting exceeds depth " + DEPTH);
        }
        try {
            switch (type) {
                case Primitive primitive -> {
                    switch (primitive.name()) {
                        case "null" -> {
                        }
                        case "boolean" -> cursor.readBoolean();
                        case "int" -> raw("int", cursor);
                        case "long" -> cursor.readLong();
                        case "float" -> cursor.readFloat();
                        case "double" -> cursor.readDouble();
                        default -> cursor.skipBytes();
                    }
                }
                case Struct struct -> {
                    for (final var field : struct.fields()) {
                        skip(field.type(), cursor);
                    }
                }
                case Union union -> {
                    final var index = cursor.readLong();
                    if (index < 0 || index >= union.branches().size()) {
                        throw Malformed.corrupt("Avro union branch index " + index + " out of range");
                    }
                    skip(union.branches().get((int) index), cursor);
                }
                case Array array -> blocks(cursor, () -> {
                    skip(array.items(), cursor);
                    return null;
                }, false);
                case Mapping mapping -> blocks(cursor, () -> {
                    cursor.skipBytes();
                    skip(mapping.values(), cursor);
                    return null;
                }, false);
                case Enumeration enumeration -> {
                    final var index = cursor.readLong();
                    if (index < 0 || index >= enumeration.symbols().size()) {
                        throw Malformed.corrupt("Avro enum symbol index " + index + " out of range");
                    }
                }
                case Fixed fixed -> cursor.skip(fixed.size());
                case Reference reference -> {
                    final var resolved = definition.named().get(reference.name());
                    if (resolved == null) {
                        throw Malformed.corrupt("unknown Avro type " + reference.name());
                    }
                    skip(resolved, cursor);
                }
            }
        } finally {
            depth--;
        }
    }

    // Guards every recursive descent, so a self-referential schema fails instead of overflowing the stack.
    private Object decode(final Type type, final Cursor cursor) {
        if (++depth > DEPTH) {
            throw Malformed.corrupt("Avro decoding nesting exceeds depth " + DEPTH);
        }
        try {
            return inner(type, cursor);
        } finally {
            depth--;
        }
    }

    private Object inner(final Type type, final Cursor cursor) {
        return switch (type) {
            case Primitive primitive -> logical(primitive, raw(primitive.name(), cursor));
            case Struct struct -> {
                final var out = new LinkedHashMap<String, Object>();
                for (final var field : struct.fields()) {
                    out.put(field.name(), decode(field.type(), cursor));
                }
                yield Collections.unmodifiableMap(out);
            }
            case Union union -> {
                final var index = cursor.readLong();
                if (index < 0 || index >= union.branches().size()) {
                    throw Malformed.corrupt("Avro union branch index " + index + " out of range");
                }
                yield decode(union.branches().get((int) index), cursor);
            }
            case Array array -> Collections.unmodifiableList(blocks(cursor, () -> decode(array.items(), cursor)));
            case Mapping mapping -> {
                final var out = new LinkedHashMap<String, Object>();
                blocks(cursor, () -> {
                    final var key = cursor.readString();
                    out.put(key, decode(mapping.values(), cursor));
                    return null;
                });
                yield Collections.unmodifiableMap(out);
            }
            case Enumeration enumeration -> {
                final var index = cursor.readLong();
                if (index < 0 || index >= enumeration.symbols().size()) {
                    throw Malformed.corrupt("Avro enum symbol index " + index + " out of range");
                }
                yield enumeration.symbols().get((int) index);
            }
            case Fixed fixed -> {
                final var bytes = cursor.readFixed(fixed.size());
                yield switch (fixed.logical()) {
                    case "decimal" -> decimal(bytes, fixed.precision(), fixed.scale());
                    case "uuid" -> Conversions.uuid(bytes);
                    case null, default -> bytes;
                };
            }
            case Reference reference -> {
                final var resolved = definition.named().get(reference.name());
                if (resolved == null) {
                    throw Malformed.corrupt("unknown Avro type " + reference.name());
                }
                yield decode(resolved, cursor);
            }
        };
    }

    // Repeated [count][items...] blocks until a zero count; a negative count is followed by a byte size (skipped)
    // then |count| items. The declared count is charged against the value budget before the items expand.
    private List<Object> blocks(final Cursor cursor, final Supplier<Object> item) {
        return blocks(cursor, item, true);
    }

    // The items of a collection's blocks, each charged to the budget; kept only when keep is set (a skip keeps none).
    private List<Object> blocks(final Cursor cursor, final Supplier<Object> item, final boolean keep) {
        final var out = keep ? new ArrayList<Object>() : null;
        while (true) {
            var count = cursor.readLong();
            if (count == 0) {
                break;
            }
            if (count < 0) {
                cursor.readLong();
                count = -count;
            }
            // count < 0 catches the wrap of -Long.MIN_VALUE.
            if (count < 0 || count > remaining) {
                throw Malformed.corrupt("Avro collection declares " + count
                        + " items, over the remaining value budget (" + remaining + ")");
            }
            remaining -= count;
            for (var index = 0L; index < count; index++) {
                final var value = item.get();
                if (keep) {
                    out.add(value);
                }
            }
        }
        return out;
    }
}
