package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.iceberg.internal.Cache;
import com.libdbm.bigdata.format.iceberg.internal.Listing;
import com.libdbm.bigdata.scan.Caches;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.External;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

/**
 * The Iceberg table {@link Format}: a directory whose {@code metadata/} lists a metadata file ({@code v<n>} or
 * {@code <n>-<uuid>}), with no file extensions. A scan takes the
 * {@link IcebergOptions} and the {@link IcebergCatalog} the {@link Context} holds (the defaults otherwise), with
 * external paths allowed when it holds {@link External}, and the
 * mutations its {@link IcebergBackend}; a scan reads the metadata and
 * manifests through the Iceberg cache of the {@link Caches} the Context holds, an SQL engine's. It is
 * registered after the Delta
 * format, so a Delta UniForm table, which also holds Iceberg metadata, is read and written as Delta, its source of
 * truth.
 */
public final class IcebergFormat implements Format {

    /**
     * The format, as {@code ServiceLoader} makes it.
     */
    public IcebergFormat() {
    }

    @Override
    public String name() {
        return "iceberg";
    }

    @Override
    public Set<String> extensions() {
        return Set.of();
    }

    @Override
    public Result<Boolean, ErrorDetails> holds(final Storage storage, final Location location) {
        final var metadata = location.child("metadata");
        if (!(metadata instanceof Ok<Location, ErrorDetails>(var directory))) {
            return metadata.cast();
        }
        try (var entries = storage.list(directory)) {
            for (final var iterator = entries.iterator(); iterator.hasNext();) {
                final var entry = iterator.next();
                if (!(entry instanceof Ok<Entry, ErrorDetails>(var found))) {
                    return entry.cast();
                }
                if (Listing.NAME.matcher(found.location().name()).matches()) {
                    return Result.ok(true);
                }
            }
        }
        return Result.ok(false);
    }

    /**
     * The metadata directory, {@code metadata}.
     *
     * @return {@code metadata}
     */
    @Override
    public Optional<String> marker() {
        return Optional.of("metadata");
    }

    /**
     * The place of {@code metadata} when {@code names} end in {@code metadata/<metadata file>} ({@link Listing#NAME}):
     * the object is the table's metadata.
     *
     * @param names the object's names below a directory, in order
     * @return the count of names before {@code metadata}, or empty when they end otherwise
     */
    @Override
    public OptionalInt depth(final List<String> names) {
        final var size = names.size();
        return size > 1 && names.get(size - 2).equals("metadata") && Listing.NAME.matcher(names.getLast()).matches()
                ? OptionalInt.of(size - 2) : OptionalInt.empty();
    }

    @Override
    public Result<Scan, ErrorDetails> open(final Storage storage, final Location location, final Context context) {
        final var options = context.find(IcebergOptions.class).orElse(IcebergOptions.defaults());
        return Result.ok(IcebergScan.builder(storage, location).options(context.find(External.class).isPresent()
                ? options.toBuilder().external(true).build() : options)
                .catalog(context.find(IcebergCatalog.class).orElse(null))
                .cache(context.find(Caches.class).map(caches -> caches.get(Cache.class, Cache::new)).orElse(null))
                .build());
    }

    @Override
    public Optional<Mutations> mutations(final Storage storage, final Location location, final Context context) {
        return Optional.of(new IcebergMutations(storage, location, context));
    }
}
