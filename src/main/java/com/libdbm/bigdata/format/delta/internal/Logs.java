package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.function.Supplier;

/**
 * The {@link DeltaLog} a transaction's statements read: one whose latest snapshot is the transaction's, which
 * {@link DeltaLog} installs, so the log has no public way to make one.
 */
public final class Logs {

    private static volatile Pinning pinning;

    private Logs() {
    }

    /**
     * Installs the log's constructor; called once, from {@link DeltaLog}.
     *
     * @param value the constructor
     */
    public static void install(final Pinning value) {
        if (pinning != null) {
            throw new IllegalStateException("The Delta log's pinning is already installed");
        }
        pinning = value;
    }

    /**
     * The log of the table at {@code root} as a transaction reads it: it exists, and its latest version and snapshot
     * are those {@code snapshot} gives; any other version is read from the storage.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param snapshot the transaction's snapshot of the table
     * @return the log
     */
    public static DeltaLog pinned(final Storage storage, final Location root, final Supplier<Snapshot> snapshot) {
        if (pinning == null) {
            try {
                Class.forName(DeltaLog.class.getName(), true, DeltaLog.class.getClassLoader());
            } catch (final ClassNotFoundException error) {
                throw new IllegalStateException("The Delta log class is missing", error);
            }
        }
        return pinning.pinned(storage, root, snapshot);
    }

    /**
     * The log's constructor of a pinned log.
     */
    @FunctionalInterface
    public interface Pinning {

        /**
         * The pinned log.
         *
         * @param storage  where the table is
         * @param root     the table's root
         * @param snapshot the transaction's snapshot of the table
         * @return the log
         */
        DeltaLog pinned(Storage storage, Location root, Supplier<Snapshot> snapshot);
    }
}
