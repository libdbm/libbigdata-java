package org.libdbm.bigdata.storage.internal;

import org.libdbm.bigdata.storage.Location;

/**
 * Holds the {@link StorageAccess} the storage package installs when {@link Location} loads.
 */
public final class StorageInternals {

    private static volatile StorageAccess access;

    private StorageInternals() {
    }

    /**
     * Install the storage implementation; called once, from the storage package.
     *
     * @param value the implementation
     */
    public static void install(final StorageAccess value) {
        if (access != null) {
            throw new IllegalStateException("Storage access is already installed");
        }
        access = value;
    }

    /**
     * The storage implementation, loading {@link Location} first if it has not loaded yet.
     *
     * @return the installed implementation
     */
    public static StorageAccess access() {
        if (access == null) {
            try {
                Class.forName(Location.class.getName(), true, Location.class.getClassLoader());
            } catch (ClassNotFoundException error) {
                throw new IllegalStateException("The storage classes are missing", error);
            }
        }
        return access;
    }
}
