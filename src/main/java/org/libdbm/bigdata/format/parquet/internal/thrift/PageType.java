package org.libdbm.bigdata.format.parquet.internal.thrift;

import org.libdbm.bigdata.core.internal.Malformed;

/**
 * A page's type.
 */
public enum PageType {
    /**
     * A version 1 data page.
     */
    DATA_PAGE,
    /**
     * An index page.
     */
    INDEX_PAGE,
    /**
     * A dictionary page.
     */
    DICTIONARY_PAGE,
    /**
     * A version 2 data page.
     */
    DATA_PAGE_V2;

    private static final PageType[] VALUES = values();

    /**
     * The PageType of {@code raw}; another value is corrupt.
     *
     * @param raw the value on the wire
     * @return the PageType
     */
    public static PageType of(final int raw) {
        if (raw < 0 || raw >= VALUES.length) {
            throw Malformed.corrupt("Invalid PageType value: " + raw);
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
