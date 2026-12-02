package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.internal.Calendar;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Column types from a sample of field text.
 */
final class Inference {

    /**
     * A time of day as DuckDB infers it: two-digit hours and minutes, optional seconds and fraction;
     * {@link Calendar#clock(String)} also reads a one-digit hour.
     */
    /**
     * The boolean texts inference reads, lower-cased.
     */
    private static final Set<String> BOOLEANS = Set.of("true", "false", "t", "f");

    private static final Pattern CLOCK = Pattern.compile("\\d{2}:\\d{2}(:\\d{2}(\\.\\d{1,6})?)?");

    private Inference() {
    }

    /**
     * The fields of the selected columns, from the sampled rows. Every field is nullable: a sample cannot prove a
     * later row has no empty field, and a caller who needs a non-nullable column gives a schema.
     *
     * @param names   the selected columns' names
     * @param indices each selected column's index in a row
     * @param rows    the parsed sample rows
     * @param options how to read
     * @return one field per selected column
     */
    static List<Field> fields(final List<String> names, final int[] indices, final List<List<String>> rows,
                              final CSVOptions options) {
        final var fields = new ArrayList<Field>(indices.length);
        for (var i = 0; i < indices.length; i++) {
            final var index = indices[i];
            final var values = new ArrayList<String>();
            for (final var row : rows) {
                if (index < row.size() && row.get(index) != null && !row.get(index).isEmpty()) {
                    values.add(row.get(index));
                }
            }
            fields.add(field(names.get(i), values, options));
        }
        return fields;
    }

    private static Field field(final String name, final List<String> values, final CSVOptions options) {
        if (values.isEmpty() || !options.infer()) {
            return Field.of(name, DataType.STRING);
        }
        // true and false, or t and f, in any case, as DuckDB infers them.
        if (values.stream().allMatch(value -> BOOLEANS.contains(value.toLowerCase(Locale.ROOT)))) {
            return Field.of(name, DataType.BOOLEAN);
        }
        // Number text padded with a leading zero (01, 00.5) is text such as a zip code, as DuckDB infers it.
        final var texts = values.stream().map(value -> Cells.normalize(value, options)).toList();
        final var padded = texts.stream().anyMatch(Cells::padded);
        // int64 whatever the magnitude: a sample cannot see every row, so a narrower width could overflow later.
        if (!padded && texts.stream().allMatch(text -> Cells.integer(text) != null)) {
            return Field.of(name, DataType.INT64);
        }
        // nan, inf and infinity are doubles, a column of only those too, as DuckDB infers them.
        if (!padded && texts.stream().allMatch(text -> Cells.floating(text) != null)) {
            // Integers mixed with floats are a lossless decimal, as Schema.infer makes them, rather than a float64
            // that would round an integer past 2^53. A non-finite value cannot be a decimal: it stays float64.
            // Plain decimal text gives its scale and digits exactly, never through a double.
            // A number longer than any decimal holds is a double: reading it exactly would cost time for nothing. A
            // value with more significant digits than a double holds is a decimal too, so its digits read back;
            // DuckDB reads it as a double.
            final var huge = values.stream().anyMatch(value -> value.length() > Conversions.LONGEST);
            final var numbers = new ArrayList<Object>(values.size());
            var integers = false;
            for (final var text : huge ? List.<String>of() : texts) {
                final var number = Cells.exact(text);
                integers |= number instanceof Long;
                numbers.add(number);
            }
            if (!huge && (integers || texts.stream().anyMatch(Cells::precise))) {
                final var meta = Conversions.infer(numbers);
                if (meta.isPresent()) {
                    return Field.of(name, DataType.DECIMAL).withDecimal(meta.get().precision(), meta.get().scale());
                }
            }
            return Field.of(name, DataType.FLOAT64);
        }
        if (options.timestamp() != null
                && values.stream().allMatch(value -> Cells.temporal(value, options.timestamp()) != null)) {
            return Field.of(name, DataType.TIMESTAMP);
        }
        if (options.date() != null
                && values.stream().allMatch(value -> Cells.temporal(value, options.date()) != null)) {
            return Field.of(name, DataType.DATE);
        }
        // Without a configured pattern, the ISO forms DuckDB infers.
        if (options.timestamp() == null && options.date() == null) {
            final var temporal = Conversions.temporal(values);
            if (temporal.isPresent()) {
                return Field.of(name, temporal.get());
            }
        }
        if (values.stream().allMatch(value -> CLOCK.matcher(value).matches() && Calendar.clock(value).isPresent())) {
            return Field.of(name, DataType.TIME);
        }
        return Field.of(name, DataType.STRING);
    }
}
