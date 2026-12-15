package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The lake tables a transaction has pinned, each as its format keeps it, taken at the table's first read: while a
 * statement of the transaction runs ({@link #run}), a format reads and writes a table through its pin, so a path and
 * an attached name of one table share it. Each pin comes with its {@link Pinned} view: whether the transaction
 * changed the table, the files it wrote there, and the participant that commits or aborts them.
 */
public final class Pins {

    private static final ScopedValue<Pins> CURRENT = ScopedValue.newInstance();

    // The transaction's id, which names what it stages.
    private final String id = UUID.randomUUID().toString();

    private final Map<Key, Held> held = new LinkedHashMap<>();
    // How many times each table has been opened through its pin.
    private final Map<String, Integer> opens = new HashMap<>();

    /**
     * Run {@code body} as a statement of the transaction holding {@code pins}.
     *
     * @param pins the transaction's pins, or null to run outside one
     * @param body the statement
     * @param <T>  what the statement gives
     * @return what it gives
     */
    public static <T> T run(final Pins pins, final Supplier<T> body) {
        return pins == null ? body.get() : ScopedValue.where(CURRENT, pins).call(body::get);
    }

    /**
     * The pins of the transaction whose statement is running.
     *
     * @return the pins, or empty outside a transaction
     */
    public static Optional<Pins> current() {
        return CURRENT.isBound() ? Optional.of(CURRENT.get()) : Optional.empty();
    }

    /**
     * The pin of the table at {@code root}, made by {@code make} at its first use.
     *
     * @param storage     where the table is
     * @param root        the table's root
     * @param kind        the format's pin
     * @param make        pins the table as it is now
     * @param view        what the transaction staged over the pin
     * @param <T>         the format's pin
     * @return the pin, or the failure to make it, which pins nothing
     */
    public synchronized <T> Result<T, ErrorDetails> pin(final Storage storage, final Location root,
            final Class<T> kind, final Supplier<Result<T, ErrorDetails>> make, final Function<T, Pinned> view) {
        opens.merge(root.toString(), 1, Integer::sum);
        final var found = find(storage, root, kind);
        if (found.isPresent()) {
            return Result.ok(found.get());
        }
        final var made = make.get();
        if (made instanceof Ok<T, ErrorDetails>(var pin)) {
            held.put(new Key(storage, root.toString(), kind), new Held(pin, view.apply(pin)));
        }
        return made;
    }

    /**
     * The pin of the table at {@code root}, if the transaction has read it.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param kind    the format's pin
     * @param <T>     the format's pin
     * @return the pin, or empty
     */
    public synchronized <T> Optional<T> find(final Storage storage, final Location root, final Class<T> kind) {
        return Optional.ofNullable(held.get(new Key(storage, root.toString(), kind))).map(entry -> kind.cast(
                entry.pin()));
    }

    /**
     * How many times the table at {@code root} has been opened through its pin: an INSERT whose query opened its
     * target read it, so its append is not blind.
     *
     * @param root the table's root
     * @return the count
     */
    public synchronized int opened(final Location root) {
        return opens.getOrDefault(root.toString(), 0);
    }

    /**
     * The transaction's id, which names the objects it stages.
     *
     * @return the id
     */
    public String id() {
        return id;
    }

    /**
     * {@code storage} as the transaction sees it: a file created through it is staged as the transaction's
     * ({@link Draft}), replacing one it staged before, and a file it staged reads, and lists, as its staged write.
     *
     * @param storage the storage
     * @return the storage as the transaction sees it
     */
    public Staging staging(final Storage storage) {
        return new Staging(storage, id, () -> drafts().stream().map(Draft::prepared).toList(), prepared -> staged(
                storage, prepared));
    }

    /**
     * The files the transaction staged.
     *
     * @return the files
     */
    public synchronized List<Draft> drafts() {
        return held.values().stream().map(Held::view).filter(Draft.class::isInstance).map(Draft.class::cast)
                .toList();
    }

    /**
     * Holds {@code prepared} as the file's staged write, in place of one staged before.
     */
    private synchronized void staged(final Storage storage, final Prepared prepared) {
        final var key = new Key(storage, prepared.location().toString(), Draft.class);
        if (held.get(key) instanceof Held(var pin, var _) && pin instanceof Draft draft) {
            draft.replace(prepared);
            return;
        }
        final var draft = new Draft(storage, prepared);
        held.put(key, new Held(draft, draft));
    }

    /**
     * What the transaction staged over each pinned table, in the order the tables were first read.
     *
     * @return the views
     */
    public synchronized List<Pinned> pinned() {
        return held.values().stream().map(Held::view).toList();
    }

    /**
     * What a transaction staged over one pinned table.
     */
    public interface Pinned {

        /**
         * Whether the transaction staged a change to the table.
         *
         * @return whether it did
         */
        boolean changed();

        /**
         * The files the transaction wrote to the table and has not deleted.
         *
         * @return the files
         */
        List<Location> written();

        /**
         * The participant that commits or aborts what was staged.
         *
         * @param id the transaction
         * @return the participant
         */
        Participant participant(String id);
    }

    private record Key(Storage storage, String root, Class<?> kind) {
    }

    private record Held(Object pin, Pinned view) {
    }
}
