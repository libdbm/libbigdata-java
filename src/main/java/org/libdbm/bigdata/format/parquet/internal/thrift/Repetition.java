package org.libdbm.bigdata.format.parquet.internal.thrift;

import org.libdbm.bigdata.core.internal.Malformed;

/**
 * A field's repetition.
 */
public enum Repetition {
    /**
     * Exactly once.
     */
    REQUIRED,
    /**
     * At most once.
     */
    OPTIONAL,
    /**
     * Any number of times.
     */
    REPEATED;

    private static final Repetition[] VALUES = values();

    /**
     * The Repetition of {@code raw}; another value is corrupt.
     *
     * @param raw the value on the wire
     * @return the Repetition
     */
    public static Repetition of(final int raw) {
        if (raw < 0 || raw >= VALUES.length) {
            throw Malformed.corrupt("Invalid FieldRepetitionType value: " + raw);
        }
        return VALUES[raw];
    }

    /**
     * The value written on the wire.
     *
     * @return the value
     */
    public int value() {
        return ordinal();
    }
}
