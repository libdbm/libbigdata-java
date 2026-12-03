package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Columns;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/**
 * An immutable, named, typed column of values. Each type has its own layout: {@link IntegerColumn} and
 * {@link FloatColumn} hold primitives by width, and nulls are a packed bitmap in which a set bit means null.
 *
 * <p>A date, timestamp or time column, and a decimal column of at most 18 digits, may be a {@link PrimitiveColumn},
 * one {@code long} a value, whose values are those a {@link ListColumn} of the type
 * gives. A BINARY column whose values share one width may be a {@link FixedColumn}, its values end to end in one
 * buffer, whose values are those a {@link ListColumn} of BINARY gives. A switch over the seven permitted classes is
 * exhaustive and needs no {@code default} case.
 *
 * <p>Index arguments are preconditions: an index outside the column throws {@link IndexOutOfBoundsException}.
 */
public sealed interface Column permits IntegerColumn, FloatColumn, StringColumn, BoolColumn, ListColumn,
        PrimitiveColumn, FixedColumn {

    /**
     * {@code pieces}, which share a name and a type, joined into one column. Integer or float pieces copy into a
     * buffer of the widest piece's type; string and boolean pieces stay typed; anything else is boxed, and a piece
     * of nulls widens to the others' type. {@link Kind#INVALID} for differing names or incompatible types, or for
     * more rows, or bytes of a fixed-width column, than an array holds. Throws {@link IllegalArgumentException} for
     * no pieces.
     *
     * @param pieces the columns to join, in order, at least one
     * @return the joined column, or an Err of kind INVALID for differing names, incompatible types or a column too
     * large for an array
     */
    static Result<Column, ErrorDetails> concat(final List<Column> pieces) {
        return Casts.concat(pieces);
    }

    /**
     * A typed column for {@code field} from boxed logical {@code values}, the column a mutation {@code Setter}
     * returns: integer and float fields get the buffer of their width (an integer coerced to double for a float
     * field), a decimal field holds each value unscaled at the field's scale ({@link Decimal}, {@code BigDecimal} or
     * a plain number scaled to it, a {@code BigInteger} taken as already unscaled), a string field is a
     * {@link StringColumn} and a boolean field a {@link BoolColumn}; a date, timestamp or time field, and a decimal
     * field of precision at most 18, holds one {@code long} a value when every value has the integer that gives it
     * back (a date at a UTC midnight, an unscaled value within a {@code long}); anything else is boxed.
     *
     * @param field  the field giving the column's name, type, scale and nullability
     * @param values the values, in row order, null for a null
     * @return the column, or an Err of kind INVALID for a value the column cannot hold
     */
    static Result<Column, ErrorDetails> of(final Field field, final List<?> values) {
        return Columns.of(field, values);
    }

    /**
     * The column name.
     *
     * @return the name, matching the column's schema field
     */
    String name();

    /**
     * The type of the column's values.
     *
     * @return the value type, which fixes the column's layout
     */
    DataType type();

    /**
     * Whether the column may hold nulls.
     *
     * @return true when nulls are allowed, even if none is present
     */
    boolean nullable();

    /**
     * The number of values.
     *
     * @return the row count, zero or more
     */
    int size();

    /**
     * Whether any value is null. A nullable column with no null in it reports false.
     *
     * @return true when at least one value is null
     */
    boolean nulls();

    /**
     * Whether the value at {@code index} is null.
     *
     * @param index the row, from 0 to {@code size() - 1}
     * @return true when that row is null
     */
    boolean isNull(int index);

    /**
     * The value at {@code index}, boxed, or null for a null.
     *
     * @param index the row, from 0 to {@code size() - 1}
     * @return the value as an instance of {@link DataType#type()}, or null for a null row
     */
    Object value(int index);

    /**
     * Every value, boxed, with nulls, as an unmodifiable list.
     *
     * @return a list of {@link #size()} boxed values, null for each null row
     */
    List<Object> values();

    /**
     * The values from {@code start} (inclusive) to {@code end} (exclusive), under the same name: a view of this
     * column's buffers, made in constant time, that holds them all reachable while it lives. {@link #copy} it to keep
     * a few rows of a large column without the rest.
     *
     * @param start the first row, inclusive
     * @param end   the row after the last, at most {@code size()}
     * @return a column of {@code end - start} rows
     */
    Column slice(int start, int end);

    /**
     * The values in buffers of their own, sized to them: a slice's rows without its parent's.
     *
     * @return a column of {@code size()} rows, equal in every value to this one
     */
    default Column copy() {
        final var rows = new int[size()];
        for (var i = 0; i < rows.length; i++) {
            rows[i] = i;
        }
        return filter(rows);
    }

    /**
     * The values from {@code start} to the end.
     *
     * @param start the first row, inclusive, at most {@code size()}
     * @return a column of {@code size() - start} rows
     */
    default Column slice(final int start) {
        return slice(start, size());
    }

    /**
     * The values at {@code indices}, in that order; an index may repeat.
     *
     * @param indices row positions, each from 0 to {@code size() - 1}
     * @return a column of {@code indices.length} rows
     */
    Column filter(int[] indices);

    /**
     * The same values under another name, sharing the immutable storage.
     *
     * @param name the name for the new column
     * @return a column of this type and these values under {@code name}
     */
    Column withName(String name);

    /**
     * Each value, null included, through {@code transform}, as a boxed column of {@code type} with this column's
     * name and nullability; {@link Kind#INVALID} when the transform gives a null for a non-nullable column.
     *
     * @param transform the function applied to each boxed value, null included
     * @param type      the type of the values {@code transform} returns
     * @return the mapped boxed column, or an Err of kind INVALID for a null in a non-nullable column
     */
    default Result<ListColumn, ErrorDetails> map(final Function<Object, Object> transform, final DataType type) {
        final var values = values();
        final var mapped = new ArrayList<Object>(values.size());
        for (final var value : values) {
            mapped.add(transform.apply(value));
        }
        return ListColumn.of(name(), type, mapped, nullable());
    }

    /**
     * This column re-typed to {@code target}, or itself when it already is. Widens only:
     * the numeric promotions {@link DataType#common} produces (integer to a wider integer, integer to float, float32
     * to float64, integer to decimal at scale 0) and a column of nulls to any type. {@link Kind#INVALID} for anything
     * else (a narrowing, a float to an integer, a decimal to a float), and for an integer a float would round:
     * float64 holds every integer only up to 2^53 (float32 up to 2^24), so a 64-bit id could otherwise become a
     * different number.
     *
     * @param target the type to convert to
     * @return the column as {@code target}, or an Err of kind INVALID for an unsupported or lossy conversion
     */
    default Result<Column, ErrorDetails> cast(final DataType target) {
        return Casts.cast(this, target);
    }

    /**
     * This decimal column's unscaled values restated from scale {@code from} to the wider scale {@code to}, so two
     * decimals written at different scales can be concatenated and compared as one column. Throws
     * {@link IllegalArgumentException} for a non-decimal column or a narrowing, which every caller avoids by
     * aligning to the wider scale.
     *
     * @param from the current scale, in digits after the decimal point
     * @param to   the new scale, at least {@code from}
     * @return a decimal column whose unscaled values are multiplied by 10^(to - from)
     */
    default Column rescale(final int from, final int to) {
        return Casts.rescale(this, from, to);
    }

    /**
     * The bytes of the column's buffers: its data and null bitmap.
     *
     * @return the size in bytes of the data and null bitmap buffers
     */
    long memory();

    /**
     * Statistics over the non-null values of a numeric column, or empty when there are none.
     *
     * @return the statistics, or empty for a non-numeric or decimal column, or one with no non-null value
     */
    Optional<ColumnStats> stats();
}
