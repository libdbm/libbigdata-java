package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Partitions;
import com.libdbm.bigdata.core.internal.Stats;
import com.libdbm.bigdata.util.JSON;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * A data file's {@code add.stats} ({@code numRecords}, and {@code minValues}, {@code maxValues} and
 * {@code nullCount} per column), accumulated across batches so a streamed write need not hold the whole file,
 * over the shared {@link Stats}. A bound is rendered by the column's logical type: a date as
 * {@code yyyy-MM-dd}, a timestamp as ISO-8601, a decimal as a JSON number at the column's scale, a string compared by
 * code point; an infinity is omitted (JSON has none) and NaN is never a bound. A struct, list or map column has no
 * statistics (Spark keeps a struct's per leaf and none for a list or map).
 *
 * <p>A decimal bound is a JSON number ({@code 12.50}), as the Delta protocol and Spark write it; some writers write it
 * as a JSON string ({@code "12.50"}). Readers take both forms, and neither is judged for skipping.
 */
public final class Statistics {

    private final Map<String, Stats> stats = new LinkedHashMap<>();
    private final Map<String, Field> fields = new LinkedHashMap<>();
    private long rows;

    /**
     * Folds in every row of {@code table}.
     *
     * @param table a batch of the file's rows, in the file's schema
     * @return these statistics
     */
    public Statistics add(final Table table) {
        rows += table.size();
        for (final var column : table.columns()) {
            final var field = table.schema().field(column.name()).orElse(null);
            if (field != null && !field.children().isEmpty()) {
                continue;
            }
            if (field != null) {
                fields.putIfAbsent(column.name(), field);
            }
            stats.put(column.name(), stats.getOrDefault(column.name(), Stats.EMPTY).add(column));
        }
        return this;
    }

    /**
     * The statistics as the JSON text of {@code add.stats}, columns in the order first seen.
     *
     * @return the JSON
     */
    public String json() {
        final var min = new LinkedHashMap<String, Object>();
        final var max = new LinkedHashMap<String, Object>();
        final var nulls = new LinkedHashMap<String, Object>();
        stats.forEach((name, value) -> {
            final var low = render(name, value.min());
            if (low != null) {
                min.put(name, low);
            }
            final var high = render(name, value.max());
            if (high != null) {
                max.put(name, high);
            }
            nulls.put(name, value.nulls());
        });
        final var out = new LinkedHashMap<String, Object>();
        out.put("numRecords", rows);
        out.put("minValues", min);
        out.put("maxValues", max);
        out.put("nullCount", nulls);
        return JSON.write(out);
    }

    /**
     * {@code value} as a bound of column {@code name} in its logical type, or null when it has none. A boolean, binary,
     * UUID or time-of-day value, which the shared statistics order for Iceberg, is no bound here (Delta declares a
     * UUID binary).
     */
    private Object render(final String name, final Object value) {
        if (value == null || value instanceof Double number && number.isInfinite() || value instanceof Boolean
                || value instanceof byte[] || value instanceof UUID || value instanceof Duration) {
            return null;
        }
        final var field = fields.get(name);
        if (field == null) {
            return value;
        }
        final var scale = field.scale() == null ? 0 : field.scale();
        return switch (field.type()) {
            case DATE, TIMESTAMP -> Partitions.value(value, field.type(), scale);
            // A number at the column's scale, as Spark writes it.
            case DECIMAL -> new BigDecimal((BigInteger) value, scale);
            default -> value;
        };
    }
}
