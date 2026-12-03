package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.StringColumn;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

/**
 * Columns and the text forms the kernel tests compare against: the forms a reference harness prints
 * for the same inputs ({@code TFN} per row for a mask, {@code type[v,...]} for a column, {@code big:} before an
 * unscaled decimal).
 */
public final class Fixtures {

    /**
     * The comparisons, in the order the reference harness runs them.
     */
    public static final List<BinaryOperator> COMPARISONS = List.of(BinaryOperator.EQUAL, BinaryOperator.UNEQUAL,
            BinaryOperator.LESS, BinaryOperator.LESSEQUAL, BinaryOperator.GREATER, BinaryOperator.GREATEREQUAL);

    private Fixtures() {
    }

    /**
     * An int64 column named x.
     *
     * @param values the values, null for a null row
     * @return the column
     */
    public static Column ints(final Long... values) {
        return IntegerColumn.of("x", DataType.INT64, Arrays.asList(values)).value();
    }

    /**
     * A float64 column named x.
     *
     * @param values the values, null for a null row
     * @return the column
     */
    public static Column doubles(final Double... values) {
        return FloatColumn.of("x", DataType.FLOAT64, Arrays.asList(values)).value();
    }

    /**
     * A decimal column named x of unscaled values.
     *
     * @param values the unscaled values, null for a null row
     * @return the column
     */
    public static Column decimals(final Long... values) {
        final var out = new ArrayList<Object>();
        for (final var value : values) {
            out.add(value == null ? null : BigInteger.valueOf(value));
        }
        return ListColumn.of("x", DataType.DECIMAL, out).value();
    }

    /**
     * A string column named x.
     *
     * @param values the values, null for a null row
     * @return the column
     */
    public static Column strings(final String... values) {
        return StringColumn.of("x", Arrays.asList(values)).value();
    }

    /**
     * A boolean column named x.
     *
     * @param values the values, null for a null row
     * @return the column
     */
    public static Column bools(final Boolean... values) {
        return BoolColumn.of("x", Arrays.asList(values)).value();
    }

    /**
     * A mask from {@code TFN} text.
     *
     * @param text T, F or N per row
     * @return the mask
     */
    public static BoolMask mask(final String text) {
        final var mask = new BoolMask(text.length());
        for (var i = 0; i < text.length(); i++) {
            if (text.charAt(i) == 'T') {
                mask.set(i);
            } else if (text.charAt(i) == 'N') {
                mask.nullify(i);
            }
        }
        return mask;
    }

    /**
     * A mask as {@code TFN} text.
     *
     * @param mask the mask
     * @return T, F or N per row
     */
    public static String text(final BoolMask mask) {
        final var out = new StringBuilder();
        for (var i = 0; i < mask.length(); i++) {
            out.append(mask.isNull(i) ? 'N' : mask.isTrue(i) ? 'T' : 'F');
        }
        return out.toString();
    }

    /**
     * A value as the reference harness prints it.
     *
     * @param value the value
     * @return its text
     */
    public static String text(final Object value) {
        return switch (value) {
            case null -> "null";
            case BigInteger big -> "big:" + big;
            case Column column -> {
                final var values = new ArrayList<String>();
                for (var i = 0; i < column.size(); i++) {
                    values.add(text(column.value(i)));
                }
                yield column.type().label() + "[" + String.join(",", values) + "]";
            }
            case BoolMask mask -> text(mask);
            default -> value.toString();
        };
    }

    /**
     * A result as the reference harness prints it, {@code ERR message} for an Err.
     *
     * @param result the result
     * @return its text
     */
    public static String text(final Result<?, ErrorDetails> result) {
        return result instanceof Ok<?, ErrorDetails>(var value) ? text(value) : "ERR " + result.error().message();
    }

    /**
     * {@code body} under each comparison, joined by spaces.
     *
     * @param body the comparison to run
     * @return the text of each result, in {@link #COMPARISONS} order
     */
    public static String all(final Function<BinaryOperator, Result<BoolMask, ErrorDetails>> body) {
        final var out = new ArrayList<String>();
        for (final var operator : COMPARISONS) {
            out.add(text(body.apply(operator)));
        }
        return String.join(" ", out);
    }
}
