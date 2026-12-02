package org.libdbm.bigdata.scan;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * What a particular format needs from the caller, carried through the format-neutral layer without it knowing the
 * type: an Iceberg catalog for a scan, an Iceberg backend for mutations. The SQL engine passes a context through
 * untouched, and a format looks up what it needs with {@link #find}. Immutable.
 */
public final class Context {

    private static final Context EMPTY = new Context(Map.of());

    private final Map<Class<?>, Object> values;

    private Context(final Map<Class<?>, Object> values) {
        this.values = values;
    }

    /**
     * A context holding nothing.
     *
     * @return the empty context
     */
    public static Context empty() {
        return EMPTY;
    }

    /**
     * A context holding {@code values}, each under its own class; a later value of one class replaces an earlier one.
     * Throws {@link NullPointerException} for a null value.
     *
     * @param values the values to carry
     * @return the context
     */
    public static Context of(final Object... values) {
        var context = EMPTY;
        for (final var value : values) {
            context = context.with(value);
        }
        return context;
    }

    /**
     * This context with {@code value} added under its own class, replacing any value of that class. Throws
     * {@link NullPointerException} for a null value.
     *
     * @param value the value to carry
     * @return a new context; this one is unchanged
     */
    public Context with(final Object value) {
        final var copy = new LinkedHashMap<>(values);
        copy.put(value.getClass(), value);
        return new Context(copy);
    }

    /**
     * The value of {@code type}: one held under exactly that class, or else the first held one that is an instance
     * of it (an implementation of an interface, say). Throws {@link NullPointerException} for a null type.
     *
     * @param type the type to look up
     * @param <T>  the type
     * @return the value, or empty when the context holds none of that type
     */
    public <T> Optional<T> find(final Class<T> type) {
        Objects.requireNonNull(type, "type");
        final var exact = values.get(type);
        if (exact != null) {
            return Optional.of(type.cast(exact));
        }
        return values.values().stream().filter(type::isInstance).map(type::cast).findFirst();
    }
}
