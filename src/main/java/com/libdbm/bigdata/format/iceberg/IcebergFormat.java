package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.format.iceberg.internal.Cache;
import com.libdbm.bigdata.format.iceberg.internal.IcebergParticipant;
import com.libdbm.bigdata.format.iceberg.internal.Listing;
import com.libdbm.bigdata.format.iceberg.internal.Metadata;
import com.libdbm.bigdata.format.iceberg.internal.Pin;
import com.libdbm.bigdata.format.iceberg.internal.Stager;
import com.libdbm.bigdata.scan.Caches;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.External;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.internal.Followed;
import com.libdbm.bigdata.scan.internal.Participant;
import com.libdbm.bigdata.scan.internal.Pins;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Prepares;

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
        final var found = context.find(IcebergOptions.class).orElse(IcebergOptions.defaults());
        final var options = context.find(External.class).isPresent() ? found.toBuilder().external(true).build()
                : found;
        final var catalog = context.find(IcebergCatalog.class).orElse(null);
        final var cache = context.find(Caches.class).map(caches -> caches.get(Cache.class, Cache::new)).orElse(null);
        final var builder = IcebergScan.builder(storage, location).options(options).catalog(catalog).cache(cache);
        // A table a prepared write in the engine's transaction log names is read as that write leaves it.
        final var followed = followed(storage, location);
        if (!(followed instanceof Ok<Optional<IcebergMetadata>, ErrorDetails>(var logged))) {
            return followed.cast();
        }
        // In a transaction the table is read as it pinned it, with what it staged.
        if (Pins.current().isPresent()) {
            final var writes = IcebergMutations.options(context);
            final var backend = Backends.of(writes, storage);
            final var pin = Pins.current().get().pin(storage, location, Pin.class,
                    () -> logged.map(metadata -> Result.<IcebergMetadata, ErrorDetails>ok(metadata))
                            .orElseGet(() -> new IcebergReader(options, catalog, cache).metadata(
                                    storage, location))
                            .map(Pin::new),
                    made -> new Pins.Pinned() {
                        @Override
                        public boolean changed() {
                            return made.metadata() != made.pinned();
                        }

                        @Override
                        public List<Location> written() {
                            return made.written();
                        }

                        @Override
                        public Participant participant(final String id) {
                            return IcebergParticipant.of(made, storage, location, backend, writes, id);
                        }
                    });
            if (!(pin instanceof Ok<Pin, ErrorDetails>(var pinned))) {
                return pin.cast();
            }
            builder.metadata(pinned.metadata());
        } else if (logged.isPresent()) {
            builder.metadata(logged.get());
        }
        return Result.ok(builder.build());
    }

    /**
     * The table at {@code root} as the prepared write the running statement's reads follow ({@link Followed}) leaves
     * it, read without writing anything: of a committed transaction, the recorded metadata; of an undecided one whose
     * write landed anyway, between the statement's listing and now, the metadata before it, since the transaction has
     * not happened for the statement.
     *
     * @return the metadata, empty to read the table as it is, or the failure reading the log or the write
     */
    private static Result<Optional<IcebergMetadata>, ErrorDetails> followed(final Storage storage,
            final Location root) {
        final var current = Followed.current();
        if (current.isEmpty()) {
            return Result.ok(Optional.empty());
        }
        return current.get().seen(root).then(seen -> {
            if (seen.isEmpty() || !"iceberg".equals(seen.get().entry().get("kind"))) {
                return Result.ok(Optional.empty());
            }
            final var write = seen.get();
            return write.followed(storage).then(followed -> Malformed.capture(() -> {
                if (!followed) {
                    return Optional.empty();
                }
                final var version = ((Number) write.token().get("version")).longValue();
                final var file = write.file();
                final Location source;
                if (write.committed()) {
                    final var staged = Malformed.unwrap(Prepares.staged(file, (String) write.token().get("id")));
                    source = Malformed.unwrap(storage.stat(staged)).isPresent() ? staged : file;
                } else {
                    source = Malformed.unwrap(file.parent().child(Backends.name(version - 1)));
                    if (Malformed.unwrap(storage.stat(source)).isEmpty()) {
                        return Optional.empty();
                    }
                }
                final var json = Metadata.read(storage, source, false);
                return Optional.of(new IcebergMetadata(write.committed() ? version : version - 1, write.committed()
                        ? file.toString() : source.toString(), json));
            }));
        });
    }

    @Override
    public Optional<Mutations> mutations(final Storage storage, final Location location, final Context context) {
        // In a transaction a write is staged over the table's pin, which its first read took.
        final var pin = Pins.current().flatMap(pins -> pins.find(storage, location, Pin.class));
        if (pin.isPresent()) {
            return Optional.of(Stager.mutations(storage, location, IcebergMutations.options(context), pin.get()));
        }
        return Optional.of(new IcebergMutations(storage, location, context));
    }
}
