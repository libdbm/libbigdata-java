package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.iceberg.IcebergBackend;
import com.libdbm.bigdata.format.iceberg.IcebergMetadata;
import com.libdbm.bigdata.format.iceberg.IcebergMutations;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The backend of a transaction's staged statements over a {@link Pin}, as Iceberg's own {@code Transaction} stages
 * them: its current metadata is the pin's, and a commit builds the next metadata over it and keeps it in place of
 * publishing it, with the files the statement wrote once it settles. A staged commit has no version, so it gives -1.
 */
public final class Stager implements IcebergBackend {

    private final Pin pin;

    /**
     * The backend staging statements over {@code pin}.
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
     * @param options the writer's options; their backend is replaced
     * @param pin     the table as the transaction has it
     * @return the mutations
     */
    public static IcebergMutations mutations(final Storage storage, final Location root, final IcebergOptions options,
            final Pin pin) {
        return new IcebergMutations(storage, root, options.toBuilder().backend(new Stager(pin)).build());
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
    public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage, final Location root,
            final boolean oversized) {
        return Result.ok(Optional.of(pin.metadata()));
    }

    @Override
    public Result<Long, ErrorDetails> commit(final Storage storage, final Location root, final Build build,
            final boolean oversized) {
        final var base = pin.metadata();
        final var built = build.metadata(Optional.of(base), base.version() + 1);
        if (!(built instanceof Ok<String, ErrorDetails>(var text))) {
            return built.cast();
        }
        return JSON.parse(text, true).then(parsed -> {
            if (!(parsed instanceof Map<?, ?> map)) {
                return Result.fail(Kind.CORRUPT, "A staged Iceberg commit built metadata that is not an object");
            }
            @SuppressWarnings("unchecked")
            final var json = (Map<String, Object>) map;
            pin.keep(new IcebergMetadata(base.version(), base.file(), json));
            return Result.ok(-1L);
        });
    }

    /**
     * Keeps the files a statement that staged its commit wrote.
     *
     * @param files the files
     */
    public void settled(final List<Location> files) {
        pin.wrote(files);
    }
}
