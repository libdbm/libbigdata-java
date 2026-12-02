package com.libdbm.bigdata.core.internal;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * What is known of one column's values without reading them again: how many are distinct, and the
 * least and greatest, each when known.
 *
 * @param distinct the distinct non-null values, or empty
 * @param low      the least value (a Long, Double or String), or null
 * @param high     the greatest value, of the same kind, or null
 */
public record Profile(OptionalLong distinct, Object low, Object high) {

    /**
     * Nothing known.
     */
    public static final Profile NONE = new Profile(OptionalLong.empty(), null, null);

    /**
     * Checks the distinct count.
     *
     * @param distinct the distinct values, or empty
     * @param low      the least value, or null
     * @param high     the greatest value, or null
     */
    public Profile {
        Objects.requireNonNull(distinct, "distinct");
    }

    /**
     * This profile with its distinct count at most {@code rows}: a filter or join keeps at most its rows' values.
     *
     * @param rows the rows, or empty for no bound
     * @return the profile
     */
    public Profile within(final OptionalLong rows) {
        if (distinct.isEmpty() || rows.isEmpty() || distinct.getAsLong() <= rows.getAsLong()) {
            return this;
        }
        return new Profile(rows, low, high);
    }
}
