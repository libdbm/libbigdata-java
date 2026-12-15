package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.DeltaLog.Transaction;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * A Delta table a transaction has read or written: the snapshot its first read saw (the pin), with what the
 * transaction staged over it. It keeps the net actions (each file added, and each pinned file removed, by key; a file
 * the transaction added and then removed is in neither, and is deleted), the protocol and metadata actions in order,
 * each statement's footprint, and the files written. Its statements read it as the pin advanced by each of them.
 */
public final class Pin {

    private static final Logger LOGGER = LoggerFactory.getLogger(Pin.class);

    private final Storage storage;
    private final Location root;
    private final Snapshot pinned;
    private final Set<String> base = new HashSet<>();
    private final Map<String, Add> adds = new LinkedHashMap<>();
    private final Map<String, Remove> removes = new LinkedHashMap<>();
    private final List<Action> others = new ArrayList<>();
    private final List<Footprint> footprints = new ArrayList<>();
    private final Set<Location> written = new LinkedHashSet<>();
    private Snapshot snapshot;
    private boolean appends = true;

    /**
     * The table at {@code root} pinned at {@code snapshot}, nothing staged.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param snapshot the snapshot the transaction's first read saw
     */
    public Pin(final Storage storage, final Location root, final Snapshot snapshot) {
        this.storage = storage;
        this.root = root;
        this.pinned = snapshot;
        this.snapshot = snapshot;
        snapshot.files().forEach(add -> base.add(add.path()));
    }

    /**
     * {@code snapshot} with {@code actions} applied, at the same version: the protocol and metadata replaced, each
     * removed file dropped and each added one put by its key, and each {@code txn} recorded.
     *
     * @param snapshot the snapshot
     * @param actions  the actions
     * @return the snapshot they make
     */
    public static Snapshot advanced(final Snapshot snapshot, final List<Action> actions) {
        var protocol = snapshot.protocol();
        var metadata = snapshot.metadata();
        final var files = new LinkedHashMap<String, Add>();
        snapshot.files().forEach(add -> files.put(add.key(), add));
        final var transactions = new LinkedHashMap<>(snapshot.transactions());
        for (final var action : actions) {
            switch (action) {
                case Protocol value -> protocol = Optional.of(value);
                case Metadata value -> metadata = value;
                case Remove value -> files.remove(value.key());
                case Add value -> files.put(value.key(), value);
                case Transaction value -> transactions.put(value.app(), value);
                default -> {
                }
            }
        }
        return new Snapshot(snapshot.version(), protocol, metadata, List.copyOf(files.values()), transactions,
                snapshot.domains(), snapshot.tombstones());
    }

    /**
     * The snapshot the transaction's first read saw.
     *
     * @return the pin
     */
    public Snapshot pinned() {
        return pinned;
    }

    /**
     * The table as the transaction reads it: the pin advanced by every staged statement.
     *
     * @return the snapshot
     */
    public Snapshot snapshot() {
        return snapshot;
    }

    /**
     * The net actions staged: the protocol and metadata actions in order, then each pinned file removed, then each
     * file added.
     *
     * @return the actions
     */
    public List<Action> actions() {
        final var actions = new ArrayList<Action>(others);
        actions.addAll(removes.values());
        actions.addAll(adds.values());
        return actions;
    }

    /**
     * What each staged DELETE, UPDATE and MERGE read, in order.
     *
     * @return the footprints
     */
    public List<Footprint> footprints() {
        return List.copyOf(footprints);
    }

    /**
     * The files the transaction wrote and has not deleted.
     *
     * @return the files
     */
    public List<Location> written() {
        return List.copyOf(written);
    }

    /**
     * Whether every statement staged was a blind append: it read nothing of the table, removed no file and changed
     * neither the protocol nor the metadata.
     *
     * @return whether it was
     */
    public boolean blind() {
        return appends && footprints.isEmpty() && removes.isEmpty() && others.isEmpty();
    }

    /**
     * Records what a statement read.
     *
     * @param footprint what it read
     */
    public void read(final Footprint footprint) {
        footprints.add(footprint);
    }

    /**
     * Keeps a statement's staged {@code actions} in place of its commit, and the {@code files} it wrote: the table
     * read from here on has the actions, and a file the transaction wrote that they remove is deleted.
     *
     * @param actions the statement's actions
     * @param append  whether the statement was an append
     * @param files   the files it wrote, relative to the root
     */
    public void absorb(final List<Action> actions, final boolean append, final List<String> files) {
        files.forEach(file -> written.add(root.child(file).value()));
        appends &= append && actions.stream().noneMatch(Remove.class::isInstance);
        final var dropped = new LinkedHashSet<String>();
        for (final var action : actions) {
            switch (action) {
                case Add add -> adds.put(add.key(), add);
                case Remove remove -> {
                    if (adds.remove(remove.key()) == null || base.contains(remove.path())) {
                        removes.putIfAbsent(remove.key(), remove);
                    }
                    if (!base.contains(remove.path())) {
                        dropped.add(remove.path());
                    }
                }
                default -> others.add(action);
            }
        }
        snapshot = advanced(snapshot, actions);
        final var live = new HashSet<String>();
        snapshot.files().forEach(add -> live.add(add.path()));
        for (final var path : dropped) {
            final var location = root.child(path).value();
            if (!live.contains(path) && written.remove(location)) {
                final var deleted = storage.delete(location);
                if (!deleted.ok()) {
                    LOGGER.warn("A file a transaction wrote and then removed is left for vacuum: {} ({})", location,
                            deleted.error());
                }
            }
        }
    }
}
