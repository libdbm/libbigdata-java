package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.External;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Scan;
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
        final var options = context.find(DeltaOptions.class).orElse(DeltaOptions.defaults());
        return Result.ok(DeltaScan.builder(storage, location).options(context.find(External.class).isPresent()
                ? options.toBuilder().external(true).build() : options).build());
    }

    @Override
    public Optional<Mutations> mutations(final Storage storage, final Location location, final Context context) {
        return Optional.of(new DeltaMutations(storage, location, context));
    }
}
