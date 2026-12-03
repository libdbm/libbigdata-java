package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Stats;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * A format-neutral predicate for pruning scan units (Parquet row groups, partition files) by column statistics. It
 * is a pruning hint: {@link #keep} is true when a unit might contain matching rows, so a unit is skipped only when
 * its statistics prove it cannot match. Unknown columns and absent statistics always keep. The SQL layer and every
 * format depend on this type, rather than on a format-specific one.
 */
public sealed interface RowFilter permits RowFilter.Compare, RowFilter.Nulls, RowFilter.And, RowFilter.Or {

    /**
     * A single {@code column OP value} comparison; {@code value} is a number, a {@link Decimal}, an {@link Instant}
     * (a date or timestamp), a string, a boolean, or a {@code byte[]}, which is copied and compared with a binary
     * column's values as unsigned bytes.
     *
     * @param column    the name of the column compared
     * @param operation the comparison operator, with the column on the left
     * @param value     the literal on the right: a number, decimal, instant, string, boolean or byte array
     * @return a {@link Compare} filter
     */
    static RowFilter compare(final String column, final FilterOp operation, final Object value) {
        return new Compare(column, operation, value);
    }

    /**
     * {@code column IS NULL} when {@code present}, else {@code column IS NOT NULL}. A unit is skipped when its null
     * count proves no row can match: no nulls for IS NULL, only nulls for IS NOT NULL.
     *
     * @param column  the name of the column tested
     * @param present true for IS NULL, false for IS NOT NULL
     * @return a {@link Nulls} filter
     */
    static RowFilter nulls(final String column, final boolean present) {
        return new Nulls(column, present);
    }

    /**
     * True if every part keeps: a part proving no match skips the unit.
     *
     * @param parts the conjuncts, copied; an empty list keeps every unit
     * @return an {@link And} filter
     */
    static RowFilter and(final List<RowFilter> parts) {
        return new And(List.copyOf(parts));
    }

    /**
     * True if any part keeps.
     *
     * @param parts the disjuncts, copied; an empty list skips every unit
     * @return an {@link Or} filter
     */
    static RowFilter or(final List<RowFilter> parts) {
        return new Or(List.copyOf(parts));
    }

    /**
     * Whether a scan unit described by {@code bounds} might contain matching rows; false means skip it.
     *
     * @param bounds the unit's statistics by column name; a column with no entry is treated as unknown and keeps
     * @return true when the unit might match, false only when its statistics prove it cannot
     */
    boolean keep(Map<String, ColumnBounds> bounds);

    /**
     * Whether one {@code row} (column name to value) matches, exactly: a reader without statistics, such as CSV,
     * filters each row with this. A null never matches a comparison, and a text value is read in the literal's type
     * ({@code "10"} against 5 compares as the number 10); text that does not read as that type does not match.
     *
     * @param row the row's values by column name; an absent column reads as null
     * @return true when the row satisfies this filter
     */
    boolean matches(Map<String, ?> row);

    /**
     * The column names referenced anywhere in this filter.
     *
     * @return the distinct names, in first-reference order for {@link And} and {@link Or}
     */
    Set<String> columns();

    /**
     * A {@code column OP value} comparison.
     *
     * @param column    the column
     * @param operation the operator
     * @param value     the literal: a number, a {@link Decimal}, an {@link Instant}, a string or a boolean; a decimal
     *                  compares exactly with any number, and an instant with an instant
     */
    record Compare(String column, FilterOp operation, Object value) implements RowFilter {

        /**
         * Beyond the range of any DECIMAL(38).
         */
        private static final Decimal HUGE = new Decimal(BigInteger.TEN.pow(40), 0);

        private static boolean nan(final Object value) {
            return (value instanceof Double number && number.isNaN()) || (value instanceof Float single
                    && single.isNaN());
        }

        /**
         * {@code value}, text, as the UUID it writes when {@code other} is a UUID, so UUID text filters a UUID
         * column; {@code value} itself otherwise, and for text that is not a UUID, which then compares with nothing.
         */
        private static Object uuid(final Object value, final Object other) {
            if (other instanceof UUID && value instanceof String text) {
                final var parsed = Conversions.uuid(text);
                if (parsed.isPresent()) {
                    return parsed.get();
                }
            }
            return value;
        }

        /**
         * Copies a {@code byte[]} {@code value}, so the filter does not change with the caller's array.
         */
        public Compare {
            value = value instanceof byte[] bytes ? bytes.clone() : value;
        }

        private static boolean comparable(final Object a, final Object b) {
            return (a instanceof Number && b instanceof Number) || (a instanceof byte[] && b instanceof byte[])
                    || (a instanceof UUID && b instanceof UUID)
                    || (a instanceof Decimal && (b instanceof Decimal || (b instanceof Number && !nan(b))))
                    || (b instanceof Decimal && a instanceof Number && !nan(a))
                    || (a instanceof String && b instanceof String) || (a instanceof Boolean && b instanceof Boolean)
                    || (a instanceof Instant && b instanceof Instant);
        }

        /**
         * {@code value}, a {@link Decimal} or a finite number, as a {@link Decimal}. An
         * infinite double is outside every decimal, the largest or smallest there.
         */
        private static Decimal exact(final Object value) {
            return switch (value) {
                case Decimal decimal -> decimal;
                case Double number when number == Double.POSITIVE_INFINITY -> HUGE;
                case Double number when number == Double.NEGATIVE_INFINITY -> new Decimal(HUGE.unscaled().negate(), 0);
                case Float number when number.isInfinite() -> number > 0 ? HUGE
                        : new Decimal(HUGE.unscaled().negate(), 0);
                case Double number -> Decimal.of(number);
                case Float number -> Decimal.of(number.doubleValue());
                case BigDecimal number -> number.scale() < 0
                        ? new Decimal(number.setScale(0).unscaledValue(), 0)
                        : new Decimal(number.unscaledValue(), number.scale());
                case BigInteger number -> new Decimal(number, 0);
                case Number number -> Decimal.of(number.longValue());
                default -> throw new IllegalArgumentException("not a number: " + value);
            };
        }

        /**
         * The order of two comparable values: numbers exactly across
         * integers and doubles, -0.0 equal to 0.0, NaN equal to NaN and above every number, a decimal exactly against
         * a decimal or a number, instants by time, strings by code point,
         * which is UTF-8 byte order and the order Parquet string statistics are written in, false below true,
         * byte arrays as unsigned bytes, the order Parquet binary statistics are written in, and UUIDs as their 16
         * bytes unsigned ({@link Conversions#compare(UUID, UUID)}).
         */
        private static int order(final Object a, final Object b) {
            if (a instanceof byte[] x && b instanceof byte[] y) {
                return Arrays.compareUnsigned(x, y);
            }
            if (a instanceof UUID x && b instanceof UUID y) {
                return Conversions.compare(x, y);
            }
            if (a instanceof Number x && b instanceof Number y) {
                return Stats.compare(x, y);
            }
            if (a instanceof Decimal || b instanceof Decimal) {
                return exact(a).compareTo(exact(b));
            }
            if (a instanceof Instant x && b instanceof Instant y) {
                return x.compareTo(y);
            }
            if (a instanceof String x && b instanceof String y) {
                return Stats.compare(x, y);
            }
            if (a instanceof Boolean x && b instanceof Boolean y) {
                return Boolean.compare(x, y);
            }
            throw new IllegalArgumentException("incomparable values: " + a + ", " + b);
        }

        @Override
        public Set<String> columns() {
            return Set.of(column);
        }

        @Override
        public boolean keep(final Map<String, ColumnBounds> bounds) {
            final var range = bounds.get(column);
            if (range == null || !range.stats()) {
                return true;
            }
            // A unit of only nulls: no comparison can be true.
            if (range.nulls() != null && range.nulls() == range.rows()) {
                return false;
            }
            final var low = range.min();
            final var high = range.max();
            final var value = uuid(this.value, low);
            // A writer that left NaN in a bound gives no order to prune by.
            if (low == null || high == null || nan(low) || nan(high) || !comparable(value, low)) {
                return true;
            }
            // NaN is left out of the bounds but is above every number, so a floating-point unit that may
            // hold one can match >, >= and = NaN whatever its max; a null count is unknown.
            final var above = operation == FilterOp.GT || operation == FilterOp.GE
                    || (operation == FilterOp.EQ && value instanceof Double number && number.isNaN());
            if (above && (low instanceof Double || high instanceof Double)
                    && (range.nans() == null || range.nans() != 0)) {
                return true;
            }
            return switch (operation) {
                case EQ -> order(value, low) >= 0 && order(value, high) <= 0;
                case NE -> {
                    // Skip only when every value equals the literal and none is null. NaN is outside the bounds and
                    // never equals the literal, so a float unit must also be known to hold no NaN.
                    if (low instanceof Double && (range.nans() == null || range.nans() != 0)) {
                        yield true;
                    }
                    final var uniform = order(low, high) == 0 && order(low, value) == 0;
                    yield !(uniform && range.nulls() != null && range.nulls() == 0);
                }
                case LT -> order(low, value) < 0;
                case LE -> order(low, value) <= 0;
                case GT -> order(high, value) > 0;
                case GE -> order(high, value) >= 0;
            };
        }

        /**
         * The literal; a {@code byte[]} is a copy.
         *
         * @return the literal
         */
        @Override
        public Object value() {
            return value instanceof byte[] bytes ? bytes.clone() : value;
        }

        /**
         * Equal to a comparison of the same column, operation and literal, a {@code byte[]} by its contents.
         */
        @Override
        public boolean equals(final Object other) {
            return other instanceof Compare that && column.equals(that.column) && operation == that.operation
                    && Objects.deepEquals(value, that.value);
        }

        @Override
        public int hashCode() {
            return Objects.hash(column, operation, value instanceof byte[] bytes ? Arrays.hashCode(bytes)
                    : Objects.hashCode(value));
        }

        @Override
        public String toString() {
            return "Compare[column=" + column + ", operation=" + operation + ", value="
                    + (value instanceof byte[] bytes ? HexFormat.of().formatHex(bytes) : value) + "]";
        }

        @Override
        public boolean matches(final Map<String, ?> row) {
            final var cell = typed(row.get(column));
            final var value = uuid(this.value, cell);
            if (cell == null || !comparable(cell, value)) {
                return false;
            }
            final var order = order(cell, value);
            return switch (operation) {
                case EQ -> order == 0;
                case NE -> order != 0;
                case LT -> order < 0;
                case LE -> order <= 0;
                case GT -> order > 0;
                case GE -> order >= 0;
            };
        }

        /**
         * {@code cell} in the literal's type when it is text: an integer first (a double rounds), then a double, a
         * decimal, an instant, a UUID, or {@code true} and {@code false}.
         */
        private Object typed(final Object cell) {
            if (!(cell instanceof String text)) {
                return cell;
            }
            if (value instanceof Decimal) {
                return ColumnBounds.typed(text, DataType.DECIMAL);
            }
            if (value instanceof Instant) {
                return Conversions.parse(text.trim()).orElse(null);
            }
            if (value instanceof Number) {
                // Not a conditional expression: one over Long and Double unboxes both to a double.
                final var integer = Conversions.integral(text);
                if (integer.isPresent()) {
                    return integer.get();
                }
                return Conversions.floating(text).orElse(null);
            }
            if (value instanceof UUID) {
                return Conversions.uuid(text).orElse(null);
            }
            if (value instanceof Boolean) {
                final var lower = text.toLowerCase(Locale.ROOT);
                return lower.equals("true") ? Boolean.TRUE : lower.equals("false") ? Boolean.FALSE : null;
            }
            return text;
        }

    }

    /**
     * {@code column IS NULL} or {@code IS NOT NULL}.
     *
     * @param column  the column
     * @param present true for IS NULL, false for IS NOT NULL
     */
    record Nulls(String column, boolean present) implements RowFilter {

        @Override
        public Set<String> columns() {
            return Set.of(column);
        }

        @Override
        public boolean keep(final Map<String, ColumnBounds> bounds) {
            final var range = bounds.get(column);
            if (range == null || !range.stats() || range.nulls() == null) {
                return true;
            }
            return present ? range.nulls() > 0 : range.nulls() < range.rows();
        }

        @Override
        public boolean matches(final Map<String, ?> row) {
            return (row.get(column) == null) == present;
        }
    }

    /**
     * Every part.
     *
     * @param parts the conjuncts
     */
    record And(List<RowFilter> parts) implements RowFilter {

        @Override
        public Set<String> columns() {
            final var out = new LinkedHashSet<String>();
            parts.forEach(part -> out.addAll(part.columns()));
            return out;
        }

        @Override
        public boolean keep(final Map<String, ColumnBounds> bounds) {
            return parts.stream().allMatch(part -> part.keep(bounds));
        }

        @Override
        public boolean matches(final Map<String, ?> row) {
            return parts.stream().allMatch(part -> part.matches(row));
        }
    }

    /**
     * Any part.
     *
     * @param parts the disjuncts
     */
    record Or(List<RowFilter> parts) implements RowFilter {

        @Override
        public Set<String> columns() {
            final var out = new LinkedHashSet<String>();
            parts.forEach(part -> out.addAll(part.columns()));
            return out;
        }

        @Override
        public boolean keep(final Map<String, ColumnBounds> bounds) {
            return parts.stream().anyMatch(part -> part.keep(bounds));
        }

        @Override
        public boolean matches(final Map<String, ?> row) {
            return parts.stream().anyMatch(part -> part.matches(row));
        }
    }
}
