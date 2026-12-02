package org.libdbm.bigdata.format.parquet.internal.thrift;

import org.libdbm.bigdata.core.internal.Malformed;

import java.util.ArrayList;

/**
 * The required fields of a footer struct, checked once the struct is read, as Apache Thrift's {@code validate()}
 * does. Each struct's field ids are below 64, so the fields read are a bit set; a
 * footer of empty structs fails at its first one, before the list holding them grows.
 */
final class Required {

    private Required() {
    }

    /**
     * {@code seen} with field {@code id} marked read.
     *
     * @param seen the fields read so far, a bit for each id
     * @param id   the field just read
     * @return the fields read
     */
    static long mark(final long seen, final int id) {
        return id >= 0 && id < 64 ? seen | 1L << id : seen;
    }

    /**
     * Throws {@link Malformed} (CORRUPT) naming each required field of {@code struct} that {@code seen} lacks.
     *
     * @param struct the struct's name in the message, such as {@code row group}
     * @param seen   the fields read, a bit for each id
     * @param ids    the required fields' ids, in the order of {@code names}
     * @param names  the required fields' names
     */
    static void check(final String struct, final long seen, final int[] ids, final String... names) {
        final var missing = new ArrayList<String>();
        for (var i = 0; i < ids.length; i++) {
            if ((seen & 1L << ids[i]) == 0) {
                missing.add(names[i]);
            }
        }
        if (!missing.isEmpty()) {
            throw Malformed.corrupt("Parquet " + struct + " lacks a required field (" + String.join(", ", missing)
                    + ")");
        }
    }
}
