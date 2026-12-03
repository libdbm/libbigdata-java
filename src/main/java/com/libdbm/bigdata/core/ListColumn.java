package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Encodings;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * A column of boxed values held in an unmodifiable list: decimal (unscaled {@link BigInteger}), binary
 * ({@code byte[]}), date and timestamp ({@link Instant}), time ({@link Duration}), interval ({@link Interval}) and
 * nested values, and any other type built boxed.
 */
public final class ListColumn implements Column {

    private static final int DEPTH = 100;

    private final String name;
    private final DataType type;
    private final List<Object> data;
    private final boolean nullable;
    // Only whether a slot is null is kept: retaining the null positions would cost more than a mostly-null
    // column's own payload, invisibly to memory().
    private final boolean nulls;

    private ListColumn(final String name, final DataType type, final List<Object> data, final boolean nullable) {
        this.name = name;
        this.type = type;
        this.data = data;
        this.nullable = nullable;
        this.nulls = nullable && data.contains(null);
    }

    /**
     * As {@link #of(String, DataType, List, boolean)}, nullable.
     *
     * @param name   the column's name, matching its schema field
     * @param type   the type of the values
     * @param values the boxed values to copy, null for a null row
     * @return the nullable column, or an Err of kind INVALID as {@link #of(String, DataType, List, boolean)} fails
     */
    public static Result<ListColumn, ErrorDetails> of(final String name, final DataType type,
            final List<?> values) {
        return of(name, type, values, true);
    }

    /**
     * A column of {@code type} holding a copy of {@code values}, or {@link Kind#INVALID} for a null in a
     * non-nullable column: one must not silently retain a null and misreport {@link #nulls()}. A string column also
     * refuses a string holding an unpaired UTF-16 surrogate, which UTF-8 cannot represent, as {@link StringColumn}
     * does.
     *
     * @param name     the column's name, matching its schema field
     * @param type     the type of the values
     * @param values   the boxed values to copy, null for a null row
     * @param nullable whether the column may hold nulls
     * @return the column, or an Err of kind INVALID for a null when {@code nullable} is false or an unpaired
     * surrogate in a string column
     */
    public static Result<ListColumn, ErrorDetails> of(final String name, final DataType type, final List<?> values,
            final boolean nullable) {
        final var copy = Collections.unmodifiableList(new ArrayList<Object>(values));
        if (!nullable && copy.contains(null)) {
            return Result.fail(Kind.INVALID, "Column \"" + name + "\" is non-nullable but contains a null value");
        }
        if (type == DataType.STRING) {
            for (var i = 0; i < copy.size(); i++) {
                if (copy.get(i) instanceof String text && Encodings.unpaired(text) >= 0) {
                    return Result.fail(Kind.INVALID, StringColumn.unpaired(name, i));
                }
            }
        }
        return Result.ok(new ListColumn(name, type, copy, nullable));
    }

    /**
     * The approximate deep size of a nested value; a revisited or too-deep node counts as a bare reference.
     */
    private static long deep(final Object value, final int depth, final Set<Object> seen) {
        return switch (value) {
            case null -> 8;
            case String text -> 8 + text.length() * 2L;
            case byte[] bytes -> 8 + bytes.length;
            case List<?> list -> {
                if (depth >= DEPTH || !seen.add(list)) {
                    yield 8;
                }
                var size = 8L;
                for (final var element : list) {
                    size += deep(element, depth + 1, seen);
                }
                yield size;
            }
            case Map<?, ?> map -> {
                if (depth >= DEPTH || !seen.add(map)) {
                    yield 8;
                }
                var size = 8L;
                for (final var entry : map.entrySet()) {
                    size += deep(entry.getKey(), depth + 1, seen) + deep(entry.getValue(), depth + 1, seen);
                }
                yield size;
            }
            default -> 8;
        };
    }

    /**
     * Statistics for a decimal column whose unscaled values sit at {@code scale}, or empty when every value is null.
     * {@link #stats()} is empty for a decimal, since only the field knows its scale.
     *
     * @param scale the number of digits after the decimal point in each unscaled value
     * @return statistics over the non-null decimal values, or empty when every value is null
     */
    public Optional<ColumnStats> stats(final int scale) {
        final var summary = new Summary();
        for (final var value : data) {
            if (value instanceof BigInteger unscaled) {
                summary.add(Double.parseDouble(Conversions.format(unscaled, scale)));
            }
        }
        return summary.stats(data.size());
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public DataType type() {
        return type;
    }

    @Override
    public boolean nullable() {
        return nullable;
    }

    @Override
    public int size() {
        return data.size();
    }

    @Override
    public boolean nulls() {
        return nulls;
    }

    @Override
    public boolean isNull(final int index) {
        return data.get(Objects.checkIndex(index, data.size())) == null;
    }

    @Override
    public Object value(final int index) {
        return data.get(Objects.checkIndex(index, data.size()));
    }

    @Override
    public List<Object> values() {
        return data;
    }

    /**
     * The interval at {@code index} of an interval column, or null for a null. Throws {@link ClassCastException} for
     * a column of another type.
     *
     * @param index the row, from 0 to {@code size() - 1}
     * @return the interval, or null for a null row
     */
    public Interval toInterval(final int index) {
        return (Interval) data.get(Objects.checkIndex(index, data.size()));
    }

    @Override
    public ListColumn slice(final int start, final int end) {
        Objects.checkFromToIndex(start, end, data.size());
        // A view of the same values: data is unmodifiable, and so is its sublist.
        return new ListColumn(name, type, data.subList(start, end), nullable);
    }

    @Override
    public ListColumn slice(final int start) {
        return slice(start, data.size());
    }

    @Override
    public ListColumn filter(final int[] indices) {
        final var out = new ArrayList<Object>(indices.length);
        for (final var index : indices) {
            out.add(data.get(Objects.checkIndex(index, data.size())));
        }
        return new ListColumn(name, type, Collections.unmodifiableList(out), nullable);
    }

    @Override
    public ListColumn withName(final String value) {
        return new ListColumn(value, type, data, nullable);
    }

    /**
     * One reference (8 bytes) a row plus the heap payload beyond it: two bytes a UTF-16 unit of a string, 16 for a
     * temporal value, 32 for an interval, 24 for a decimal, the bytes of a binary value, and the
     * deep size of a nested one (shared substructures once, bounded in depth). Under-counting would let a boxed
     * column slip past a memory budget.
     */
    @Override
    public long memory() {
        var size = data.size() * 8L;
        switch (type) {
            case STRING -> {
                for (final var value : data) {
                    if (value instanceof String text) {
                        size += text.length() * 2L;
                    }
                }
            }
            case TIMESTAMP, DATE, TIME -> {
                for (final var value : data) {
                    if (value instanceof Instant || value instanceof Duration) {
                        size += 16;
                    }
                }
            }
            case INTERVAL, UUID -> {
                for (final var value : data) {
                    if (value != null) {
                        size += 32;
                    }
                }
            }
            case DECIMAL -> {
                for (final var value : data) {
                    if (value instanceof BigInteger) {
                        size += 24;
                    }
                }
            }
            case BINARY -> {
                for (final var value : data) {
                    if (value instanceof byte[] bytes) {
                        size += bytes.length;
                    }
                }
            }
            case LIST, MAP, STRUCT -> {
                final Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<>());
                for (final var value : data) {
                    size += deep(value, 0, seen) - 8;
                }
            }
            default -> {
            }
        }
        return size;
    }

    /**
     * Statistics for a boxed numeric column; empty for a decimal (see {@link #stats(int)}) and other types.
     */
    @Override
    public Optional<ColumnStats> stats() {
        if (!type.numeric() || type == DataType.DECIMAL || data.isEmpty()) {
            return Optional.empty();
        }
        final var summary = new Summary();
        for (final var value : data) {
            switch (value) {
                case Long number -> summary.add(number);
                case Integer number -> summary.add((long) number);
                case Number number -> summary.add(number.doubleValue());
                case null, default -> {
                }
            }
        }
        return summary.stats(data.size());
    }

    @Override
    public String toString() {
        return "ListColumn(" + name + ": " + type + ", " + data.size() + " rows)";
    }

    /**
     * The values, for {@link Installer}.
     */
    List<Object> data() {
        return data;
    }
}
