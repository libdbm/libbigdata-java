package org.libdbm.bigdata.core.internal;

import org.libdbm.bigdata.core.IntegerColumn;

/**
 * Holds the {@link Access} the core package installs when its column classes load.
 */
public final class Internals {

    private static volatile Access access;

    private Internals() {
    }

    /**
     * Install the core implementation; called once, from the core package.
     */
    public static void install(final Access value) {
        if (access != null) {
            throw new IllegalStateException("Internal access is already installed");
        }
        access = value;
    }

    /**
     * The core implementation, loading the core column classes first if they have not loaded yet.
     */
    public static Access access() {
        if (access == null) {
            try {
                Class.forName(IntegerColumn.class.getName(), true, IntegerColumn.class.getClassLoader());
            } catch (ClassNotFoundException error) {
                throw new IllegalStateException("Core column classes are missing", error);
            }
        }
        return access;
    }
}
