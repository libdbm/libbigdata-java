package org.libdbm.bigdata.core;

/**
 * Statistics over the non-null values of a numeric column.
 *
 * @param min       the smallest value: a {@link Long} for an integer column, a {@link Double} otherwise
 * @param max       the largest value, of the same type as {@code min}
 * @param mean      the mean
 * @param deviation the population standard deviation
 * @param nulls     the number of nulls
 * @param distinct  the number of distinct values, counted up to a cap of 65536: a column with more reports the cap
 */
public record ColumnStats(Number min, Number max, double mean, double deviation, int nulls, int distinct) {
}
