package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.*;
import com.libdbm.bigdata.scan.*;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLInvariantEvaluator;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Paths;
import com.libdbm.bigdata.storage.internal.References;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;

/**
 * The files a statement names: a path resolved against the engine's mounts, within its sandbox, and the file
 * registered in a catalog as a table read through {@code scan}'s {@link Formats} (the engine's
 * {@link EngineOptions#formats}), and the {@link Mutations} its DML writes through.
 */
public final class Sources {

    private Sources() {
    }

    /**
     * Resolve a path from a SQL statement against the mounts of {@code options}. A relative
     * path resolves against the first mount; an absolute path or URI must name a mounted storage (by scheme and
     * authority) and lie within that mount's root, unless {@link EngineOptions#external} lifts the root check.
     *
     * <p>A local mount's {@code confine} resolves symlinks and gives the canonical location it checked, so the file
     * opened is the one checked rather than one a symlink swap could redirect between check and open. A residual
     * check-then-open race on the resolved path remains.
     *
     * @param text    the path as the statement wrote it
     * @param options the engine's settings
     * @return the target, or an Err of kind DENIED for a path that is not a location, names no mounted storage or
     * lies outside every mount root (traversal, an absolute path, a symlink escape)
     */
    public static Result<Target, ErrorDetails> resolve(final String text, final EngineOptions options) {
        final var parsed = Location.parse(text);
        if (!(parsed instanceof Ok<Location, ErrorDetails>(var location))) {
            return deny(text, "is not a location: " + parsed.error().message());
        }
        final var relative = location.scheme().equals("file") && !Paths.HOST.isAbsolute(location.path());
        final var mounts = relative ? options.mounts().stream().limit(1).toList()
                : options.mounts().stream().filter(mount -> mount.root().scheme().equals(location.scheme())
                && mount.root().authority().equals(location.authority())).toList();
        if (mounts.isEmpty()) {
            return deny(text, "names no mounted storage");
        }
        for (final var mount : mounts) {
            final var resolved = relative ? References.relative(mount.root(), text, Paths.HOST) : parsed;
            if (!(resolved instanceof Ok<Location, ErrorDetails>(var candidate))) {
                return deny(text, "resolves outside " + mount.root());
            }
            if (options.external()) {
                return Result.ok(new Target(mount.storage(), candidate));
            }
            if (mount.storage().confine(mount.root(), candidate) instanceof Ok<Location, ErrorDetails>(var checked)) {
                return Result.ok(new Target(mount.storage(), checked));
            }
        }
        return deny(text, "resolves outside every mount root");
    }

    private static <T> Result<T, ErrorDetails> deny(final String text, final String why) {
        return Result.fail(Kind.DENIED, "Access denied: \"" + text + "\" " + why
                + " (mount its storage, or set allowExternalPaths to reach outside a mount root)");
    }

    /**
     * Whether {@code target} is a file or a table a table format holds, for {@link #register}.
     *
     * @param target  the resolved location
     * @param text    the path as the caller wrote it, for the message
     * @param options the engine's settings, whose formats are asked
     * @return Ok, or an Err of kind MISSING {@code File not found: path}, or the failure to look
     */
    public static Result<Void, ErrorDetails> exists(final Target target, final String text,
                                                    final EngineOptions options) {
        final var entry = target.storage().stat(target.location());
        if (!(entry instanceof Ok<Optional<Entry>, ErrorDetails>(var found))) {
            return entry.cast();
        }
        if (found.isPresent() && !found.get().directory()) {
            return Result.ok(null);
        }
        final var table = options.formats().table(target.storage(), target.location());
        if (!(table instanceof Ok<Boolean, ErrorDetails>(var yes))) {
            return table.cast();
        }
        return yes ? Result.ok(null) : Result.fail(Kind.MISSING, "File not found: " + text);
    }

    /**
     * Register the file at {@code target} in {@code catalog} as {@code key}. When its format finds a schema cheaply,
     * the catalog holds an empty table of that schema and a {@link Catalog.Source} that scans the file each time a
     * query reads it; otherwise the file is read whole, under the library's caps. A source is shared by every scan of
     * the file in a query, so a pushed filter belongs to each scan node, never to the source. The source holds the rows
     * the format's metadata reports ({@link Scan#rows}), read once now; a failure to read them is no estimate, never a
     * failed query.
     *
     * @param catalog the catalog to register in
     * @param key     the table's name or file key
     * @param target  the resolved file
     * @param label   the name of the table, for display
     * @param options the engine's settings, whose formats read the file
     * @return Ok, or an Err of kind UNSUPPORTED for a format no installed format reads, or the reader's failure
     */
    public static Result<Void, ErrorDetails> register(final Catalog catalog, final String key, final Target target,
                                                      final String label, final EngineOptions options) {
        return read(key, target, label, options).map(change -> {
            change.accept(catalog);
            return null;
        });
    }

    /**
     * The file at {@code target} read as {@link #register} reads it, and the change that registers it in a catalog,
     * made as one change under the catalog's lock; nothing is registered until the change is applied.
     *
     * @param key     the table's name or file key
     * @param target  the resolved file
     * @param label   the name of the table, for display
     * @param options the engine's settings, whose formats read the file
     * @return the change, or an Err as {@link #register} gives
     */
    public static Result<Consumer<Catalog>, ErrorDetails> read(final String key, final Target target,
                                                               final String label, final EngineOptions options) {
        final var opened = open(target, options);
        if (!(opened instanceof Ok<Scan, ErrorDetails>(var scan))) {
            return opened.cast();
        }
        final var schema = scan.schema();
        if (!(schema instanceof Ok<Optional<Schema>, ErrorDetails>(var found))) {
            return schema.cast();
        }
        if (found.isPresent()) {
            // The rows the metadata reports, read once; a failure is no estimate.
            final var rows = scan.rows() instanceof Ok<OptionalLong, ErrorDetails>(var count) ? count
                    : OptionalLong.empty();
            final var source = new Catalog.Source(target.location().toString(), found.get(),
                    () -> open(target, options), rows);
            return Result.ok(catalog -> {
                synchronized (catalog) {
                    catalog.register(key, Table.empty(label, found.get()));
                    catalog.register(key, source);
                }
            });
        }
        final var table = scan.read(ScanOptions.defaults());
        if (!(table instanceof Ok<Table, ErrorDetails>(var value))) {
            return table.cast();
        }
        // A file read whole replaces any lazy source the name held, so the scan reads this table.
        return Result.ok(catalog -> {
            synchronized (catalog) {
                catalog.removeSource(key);
                catalog.register(key, value);
            }
        });
    }

    /**
     * The file or table at {@code target}, read whole under the library's caps, for a MERGE source.
     *
     * @param target  the resolved file
     * @param options the engine's settings, whose formats read the file
     * @return the table, or an Err of kind UNSUPPORTED for a format no installed format reads, or the reader's
     * failure
     */
    public static Result<Table, ErrorDetails> read(final Target target, final EngineOptions options) {
        return read(target, options, ScanOptions.defaults());
    }

    /**
     * The whole table at {@code target}, through the engine's formats, under {@code caps}.
     *
     * @param target  the resolved table root
     * @param options the engine's settings
     * @param caps    the row and byte caps of the read
     * @return the table, or an Err of kind LIMIT past the caps, or as {@link #read(Target, EngineOptions)} fails
     */
    public static Result<Table, ErrorDetails> read(final Target target, final EngineOptions options,
                                                   final ScanOptions caps) {
        return open(target, options).then(scan -> scan.read(caps));
    }

    /**
     * The row-level writes of the table at {@code target}, through the engine's formats, so the format that holds the
     * table writes it and the engine's context reaches it. The context carries an {@link SQLInvariantEvaluator} unless
     * it already holds an {@link InvariantEvaluator}, so a Delta table's invariants are checked on every row INSERT,
     * UPDATE and MERGE write. The engine's external paths setting reaches the format as {@link External}
     * ({@link #context}).
     *
     * @param target  the resolved table root
     * @param options the engine's settings
     * @return the mutations, or an Err of kind UNSUPPORTED when no format can write there, or the failure to look
     */
    public static Result<Mutations, ErrorDetails> mutations(final Target target, final EngineOptions options) {
        final var context = context(options);
        final var evaluated = context.find(InvariantEvaluator.class).isPresent() ? context
                : context.with(new SQLInvariantEvaluator());
        return options.formats().mutations(target.storage(), target.location(), evaluated);
    }

    private static Result<Scan, ErrorDetails> open(final Target target, final EngineOptions options) {
        return options.formats().open(target.storage(), target.location(), context(options));
    }

    /**
     * The engine's context, holding {@link External} when the engine allows external paths, so a table's log or
     * metadata may name files outside its root, for both its scans and its writes.
     */
    private static Context context(final EngineOptions options) {
        return options.external() ? options.context().with(new External()) : options.context();
    }

    /**
     * A location on a mounted storage.
     *
     * @param storage  the mounted storage
     * @param location the location on it
     */
    public record Target(Storage storage, Location location) {

        /**
         * Checks the components.
         *
         * @param storage  the storage
         * @param location the location
         */
        public Target {
            Objects.requireNonNull(storage, "storage");
            Objects.requireNonNull(location, "location");
        }
    }
}
