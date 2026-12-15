package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.delta.DeltaCoordinator;
import com.libdbm.bigdata.format.delta.DeltaLog;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaMutations;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;

/**
 * The coordinator of a transaction's staged statements over a {@link Pin}: each statement reads the pin's snapshot
 * ({@link Commits#log}), and its commit keeps the actions its build gives for the version after the pin, publishing
 * nothing, then hands them to the pin with the files the statement wrote once it settles ({@link Commits#settle}). A
 * staged commit has no version, so it gives -1.
 */
public final class Stager implements DeltaCoordinator {

    private final Pin pin;
    private List<Action> kept;
    private boolean append;

    /**
     * The coordinator staging statements over {@code pin}.
     *
     * @param pin the table as the transaction has it
     */
    public Stager(final Pin pin) {
        this.pin = pin;
    }

    /**
     * The mutations of the table at {@code root}, written with {@code options}, staged over {@code pin}.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param options the writer's options; their coordinator is replaced
     * @param pin     the table as the transaction has it
     * @return the mutations
     */
    public static DeltaMutations mutations(final Storage storage, final Location root, final DeltaOptions options,
            final Pin pin) {
        return new DeltaMutations(storage, root, options.toBuilder().coordinator(new Stager(pin)).build());
    }

    /**
     * The table as the transaction has it.
     *
     * @return the pin
     */
    public Pin pin() {
        return pin;
    }

    @Override
    public Result<Long, ErrorDetails> commit(final DeltaLog log, final Build build, final String label) {
        final var actions = build.actions(pin.snapshot().version() + 1);
        if (!(actions instanceof Ok<List<Action>, ErrorDetails>(var built))) {
            return actions.cast();
        }
        kept = List.copyOf(built);
        append = "append".equals(label);
        return Result.ok(-1L);
    }

    /**
     * Hands the actions the last commit kept to the pin, with the files the statement wrote.
     *
     * @param files the files, relative to the root
     */
    public void settled(final List<String> files) {
        if (kept != null) {
            pin.absorb(kept, append, files);
            kept = null;
        }
    }
}
