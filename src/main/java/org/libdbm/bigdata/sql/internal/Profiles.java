package org.libdbm.bigdata.sql.internal;

import org.libdbm.bigdata.core.Column;
import org.libdbm.bigdata.core.internal.Profile;
import org.libdbm.bigdata.core.internal.Sketch;

import java.util.Collections;
import java.util.Map;
import java.util.OptionalLong;
import java.util.WeakHashMap;

/**
 * In-memory columns' profiles: each column sketched once, in one pass that also finds its
 * least and greatest number or text, and kept for as long as the column is, by identity.
 */
public final class Profiles {

    private static final Map<Column, Profile> KNOWN = Collections.synchronizedMap(new WeakHashMap<>());

    private Profiles() {
    }

    /**
     * {@code column}'s profile, sketched the first time it is asked for.
     *
     * @param column the column
     * @return the profile
     */
    public static Profile of(final Column column) {
        final var known = KNOWN.get(column);
        if (known != null) {
            return known;
        }
        final var made = sketch(column);
        KNOWN.put(column, made);
        return made;
    }

    private static Profile sketch(final Column column) {
        final var sketch = new Sketch();
        Comparable<Object> low = null;
        Comparable<Object> high = null;
        var ordered = true;
        for (var i = 0; i < column.size(); i++) {
            final var value = normal(column.value(i));
            if (value == null) {
                continue;
            }
            sketch.add(value);
            if (!ordered) {
                continue;
            }
            if (!(value instanceof Long || value instanceof Double || value instanceof String)
                    || low != null && low.getClass() != value.getClass()) {
                ordered = false;
                continue;
            }
            @SuppressWarnings("unchecked") final var comparable = (Comparable<Object>) value;
            if (low == null || comparable.compareTo(low) < 0) {
                low = comparable;
            }
            if (high == null || comparable.compareTo(high) > 0) {
                high = comparable;
            }
        }
        final var distinct = Math.min(sketch.estimate(), column.size());
        return new Profile(OptionalLong.of(distinct), ordered ? low : null, ordered ? high : null);
    }

    /**
     * A value as profiles compare it: every integer a Long, every float a Double.
     */
    private static Object normal(final Object value) {
        return switch (value) {
            case Integer number -> number.longValue();
            case Short number -> number.longValue();
            case Byte number -> number.longValue();
            case Float number -> number.doubleValue();
            case null, default -> value;
        };
    }
}
