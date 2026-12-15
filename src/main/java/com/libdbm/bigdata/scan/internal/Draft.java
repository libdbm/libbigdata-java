package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Objects;

/**
 * A plain file a transaction staged ({@code COPY ... TO}), held among its {@link Pins}: the latest write of the file,
 * which commits it as a {@link FileParticipant}. A later write of the file replaces it; both stage to the same object,
 * so the earlier is not aborted.
 */
public final class Draft implements Pins.Pinned {

    private final Storage storage;
    private volatile Prepared prepared;

    /**
     * The file {@code prepared} stages, in {@code storage}.
     *
     * @param storage  where the file is
     * @param prepared its staged write
     */
    public Draft(final Storage storage, final Prepared prepared) {
        this.storage = Objects.requireNonNull(storage, "storage");
        this.prepared = Objects.requireNonNull(prepared, "prepared");
    }

    /**
     * The file's latest staged write.
     *
     * @return the write
     */
    public Prepared prepared() {
        return prepared;
    }

    /**
     * Replaces the file's staged write with {@code later}.
     *
     * @param later the later write
     */
    public void replace(final Prepared later) {
        prepared = Objects.requireNonNull(later, "later");
    }

    @Override
    public boolean changed() {
        return true;
    }

    /**
     * None: the staged object is the participant's to delete.
     */
    @Override
    public List<Location> written() {
        return List.of();
    }

    @Override
    public Participant participant(final String id) {
        return new FileParticipant(storage, prepared);
    }
}
