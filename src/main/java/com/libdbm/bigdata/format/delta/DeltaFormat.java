package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Commits;
import com.libdbm.bigdata.format.delta.internal.DeltaParticipant;
import com.libdbm.bigdata.format.delta.internal.Pin;
import com.libdbm.bigdata.format.delta.internal.Stager;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.External;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.internal.Followed;
import com.libdbm.bigdata.scan.internal.Participant;
import com.libdbm.bigdata.scan.internal.Pins;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

/**
 * The Delta table {@link Format}: a directory holding a {@code _delta_log}, with no file extensions. A scan takes the
 * {@link DeltaOptions} the {@link Context} holds (the defaults otherwise), with external paths allowed when it
 * holds {@link External}, and the mutations also its
 * {@code InvariantEvaluator} and {@link DeltaCoordinator}. It is the format
 * {@code Formats.mutations} falls back to, so an insert into an empty location creates a Delta
 * table (SQL's INSERT does so only with {@code EngineOptions.create}); it is registered before any Iceberg format, since a Delta UniForm table also holds Iceberg metadata.
 */
public final class DeltaFormat implements Format {

    /**
     * The format, as {@code ServiceLoader} makes it.
     */
    public DeltaFormat() {
    }

    @Override
    public String name() {
        return "delta";
    }

    @Override
    public Set<String> extensions() {
        return Set.of();
    }

    @Override
    public Result<Boolean, ErrorDetails> holds(final Storage storage, final Location location) {
        return new DeltaLog(storage, location).exists();
    }

    /**
     * The place of the first {@code _delta_log} among {@code names}: the object is in the table's log.
     *
     * @param names the object's names below a directory, in order
     * @return the count of names before {@code _delta_log}, or empty when there is none
     */
    /**
     * The log directory, {@code _delta_log}.
     *
     * @return {@code _delta_log}
     */
    @Override
    public Optional<String> marker() {
        return Optional.of("_delta_log");
    }

    @Override
    public OptionalInt depth(final List<String> names) {
        final var log = names.indexOf("_delta_log");
        return log < 0 ? OptionalInt.empty() : OptionalInt.of(log);
    }

    @Override
    public Result<Scan, ErrorDetails> open(final Storage storage, final Location location, final Context context) {
        final var options = context.find(DeltaOptions.class).orElse(DeltaOptions.defaults()).toBuilder();
        context.find(External.class).ifPresent(_ -> options.external(true));
        // A table a prepared write in the engine's transaction log names is read as that write leaves it.
        final var followed = followed(storage, location);
        if (!(followed instanceof Ok<Optional<Snapshot>, ErrorDetails>(var logged))) {
            return followed.cast();
        }
        // In a transaction the table is read as it pinned it, with what it staged.
        if (Pins.current().isPresent()) {
            final var coordinator = new Commits(storage, location, DeltaMutations.options(context)).coordinator();
            final var pin = Pins.current().get().pin(storage, location, Pin.class,
                    () -> logged.map(snapshot -> Result.<Snapshot, ErrorDetails>ok(snapshot))
                            .orElseGet(() -> new DeltaLog(storage, location).snapshot(null, null)).map(
                                    snapshot -> new Pin(storage, location, snapshot)),
                    made -> new Pins.Pinned() {
                        @Override
                        public boolean changed() {
                            return !made.actions().isEmpty();
                        }

                        @Override
                        public List<Location> written() {
                            return made.written();
                        }

                        @Override
                        public Participant participant(final String id) {
                            return DeltaParticipant.of(made, storage, location, coordinator, id);
                        }
                    });
            if (!(pin instanceof Ok<Pin, ErrorDetails>(var pinned))) {
                return pin.cast();
            }
            options.coordinator(new Stager(pinned));
        } else if (logged.isPresent()) {
            options.coordinator(new Stager(new Pin(storage, location, logged.get())));
        }
        return Result.ok(DeltaScan.builder(storage, location).options(options.build()).build());
    }

    /**
     * The table at {@code root} as the prepared write the running statement's reads follow ({@link Followed}) leaves
     * it, read without writing anything: of a committed transaction, the snapshot before the recorded version with the
     * recorded actions applied; of an undecided one whose write landed anyway, between the statement's listing and
     * now, the version before it, since the transaction has not happened for the statement.
     *
     * @return the snapshot, empty to read the table as it is, or the failure reading the log or the write
     */
    private static Result<Optional<Snapshot>, ErrorDetails> followed(final Storage storage, final Location root) {
        final var current = Followed.current();
        if (current.isEmpty()) {
            return Result.ok(Optional.empty());
        }
        return current.get().seen(root).then(seen -> {
            if (seen.isEmpty() || !"delta".equals(seen.get().entry().get("kind"))) {
                return Result.ok(Optional.empty());
            }
            final var write = seen.get();
            return write.followed(storage).then(followed -> {
                if (!followed) {
                    return Result.ok(Optional.empty());
                }
                final var version = Long.parseLong(write.file().name().split("\\.")[0]);
                return new DeltaLog(storage, root).snapshot(version - 1, null).then(base -> {
                    if (!write.committed()) {
                        return Result.ok(Optional.of(base));
                    }
                    return write.recorded(storage).map(text -> {
                        final var actions = text.lines().filter(line -> !line.isBlank()).map(Actions::parse).flatMap(
                                Optional::stream).toList();
                        final var next = Pin.advanced(base, actions);
                        return Optional.of(new Snapshot(version, next.protocol(), next.metadata(), next.files(),
                                next.transactions(), next.domains(), next.tombstones()));
                    });
                });
            });
        });
    }

    @Override
    public Optional<Mutations> mutations(final Storage storage, final Location location, final Context context) {
        // In a transaction a write is staged over the table's pin, which its first read took.
        final var pin = Pins.current().flatMap(pins -> pins.find(storage, location, Pin.class));
        if (pin.isPresent()) {
            return Optional.of(Stager.mutations(storage, location, DeltaMutations.options(context), pin.get()));
        }
        return Optional.of(new DeltaMutations(storage, location, context));
    }
}
