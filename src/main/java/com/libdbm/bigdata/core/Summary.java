package com.libdbm.bigdata.core;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/**
 * Accumulates {@link ColumnStats}: Welford's online mean and variance, which is stable for large magnitudes, and a
 * distinct-value set bounded at {@link #CAP}, so a high-cardinality column cannot allocate a set as large as itself.
 */
final class Summary {

    /**
     * The cap on the distinct-value probe.
     */
    static final int CAP = 1 << 16;

    private final Set<Number> seen = new HashSet<>();
    private Number min;
    private Number max;
    private double low = Double.POSITIVE_INFINITY;
    private double high = Double.NEGATIVE_INFINITY;
    private double mean;
    private double squares;
    private int count;

    /**
     * Fold in an integer value.
     */
    void add(final long value) {
        if (count == 0 || value < min.longValue()) {
            min = value;
        }
        if (count == 0 || value > max.longValue()) {
            max = value;
        }
        welford(value);
        distinct(value);
    }

    /**
     * Fold in a floating-point value.
     */
    void add(final double value) {
        if (value < low) {
            low = value;
            min = value;
        }
        if (value > high) {
            high = value;
            max = value;
        }
        welford(value);
        // 0.0 and -0.0 are one value.
        distinct(value == 0 ? 0.0 : value);
    }

    private void welford(final double value) {
        count++;
        final var delta = value - mean;
        mean += delta / count;
        squares += delta * (value - mean);
    }

    private void distinct(final Number value) {
        if (seen.size() < CAP) {
            seen.add(value);
        }
    }

    /**
     * The statistics for a column of {@code size} rows, or empty when no value was folded in.
     */
    Optional<ColumnStats> stats(final int size) {
        if (count == 0) {
            return Optional.empty();
        }
        final var variance = squares / count;
        final var deviation = variance > 0 ? Math.sqrt(variance) : 0.0;
        // An all-NaN float column never sets min or max, so it reports the infinite starting bounds.
        final var lower = min == null ? Double.POSITIVE_INFINITY : min;
        final var upper = max == null ? Double.NEGATIVE_INFINITY : max;
        return Optional.of(new ColumnStats(lower, upper, mean, deviation, size - count, seen.size()));
    }
}
