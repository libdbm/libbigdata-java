package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.format.iceberg.IcebergMetadata;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.storage.Location;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * An Iceberg table a transaction has read or written: the metadata its first read saw (the pin), then the metadata its
 * last staged statement built, which the next statement reads; what each DELETE, UPDATE and MERGE read; and the files
 * the statements wrote.
 */
public final class Pin {

    private final IcebergMetadata pinned;
    private final List<Mutations.Where> footprints = new ArrayList<>();
    private final Set<Location> written = new LinkedHashSet<>();
    private IcebergMetadata metadata;

    /**
     * The table pinned at {@code metadata}, nothing staged.
     *
     * @param metadata the metadata the transaction's first read saw
     */
    public Pin(final IcebergMetadata metadata) {
        this.pinned = metadata;
        this.metadata = metadata;
    }

    /**
     * The metadata the transaction's first read saw.
     *
     * @return the pin
     */
    public IcebergMetadata pinned() {
        return pinned;
    }

    /**
     * The table as the transaction reads it: the metadata the last staged statement built, with the pin's version and
     * file, or the pin.
     *
     * @return the metadata
     */
    public IcebergMetadata metadata() {
        return metadata;
    }

    /**
     * What each staged DELETE, UPDATE and MERGE read, in order: its predicate, or null for a MERGE, which read the
     * whole table.
     *
     * @return the predicates
     */
    public List<Mutations.Where> footprints() {
        return Collections.unmodifiableList(new ArrayList<>(footprints));
    }

    /**
     * The files the statements wrote.
     *
     * @return the files
     */
    public List<Location> written() {
        return List.copyOf(written);
    }

    /**
     * Records what a statement read.
     *
     * @param where its predicate, or null for the whole table
     */
    public void read(final Mutations.Where where) {
        footprints.add(where);
    }

    /**
     * Keeps the metadata a statement built over the last, in place of publishing it.
     *
     * @param built the metadata
     */
    public void keep(final IcebergMetadata built) {
        metadata = built;
    }

    /**
     * Keeps the files a statement wrote.
     *
     * @param files the files
     */
    public void wrote(final List<Location> files) {
        written.addAll(files);
    }
}
