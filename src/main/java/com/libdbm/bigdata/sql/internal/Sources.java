package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.dataset.DatasetScan;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.External;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.InvariantEvaluator;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.scan.internal.Followed;
import com.libdbm.bigdata.scan.internal.Pins;
import com.libdbm.bigdata.scan.internal.Staging;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLInvariantEvaluator;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Paths;
import com.libdbm.bigdata.storage.internal.References;

import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.SequencedMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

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
     * <p>A glob ({@code *} or {@code ?}) may hold no {@code ..} segment anywhere, even one that normalization keeps
     * inside the mount: what a glob matches is listed below its first ancestor free of wildcards, and is clearest
     * when no part of it climbs.
     *
     * @return the target, or an Err of kind DENIED for a path that is not a location, names no mounted storage or
     * lies outside every mount root (traversal, an absolute path, a symlink escape), or is a glob holding {@code ..},
     * or of kind INVALID ({@code A path cannot hold a NUL character}) for one holding a NUL
     */
    public static Result<Target, ErrorDetails> resolve(final String text, final EngineOptions options) {
        if (text.indexOf('\0') >= 0) {
            return Result.fail(Kind.INVALID, "A path cannot hold a NUL character");
        }
        if (glob(text) && Arrays.asList(text.split("[/\\\\]")).contains("..")) {
            return deny(text, "is a glob holding \"..\"");
        }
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
                return Result.ok(viewed(new Target(mount.storage(), candidate)));
            }
            if (mount.storage().confine(mount.root(), candidate) instanceof Ok<Location, ErrorDetails>(var checked)) {
                // The root as confine gives its locations, canonical, so a table is looked for up to it alone.
                final var root = mount.storage().confine(mount.root(), mount.root());
                return Result.ok(viewed(new Target(mount.storage(), checked, root.ok() ? root.value() : mount
                        .root())));
            }
        }
        return deny(text, "resolves outside every mount root");
    }

    /**
     * {@code target} as the running transaction sees it: over its {@link Staging} when it names a file the
     * transaction staged, or, as a glob or directory, lists one; otherwise as it is, so a lake table keeps the storage
     * its pin is keyed by.
     */
    private static Target viewed(final Target target) {
        final var pins = Pins.current();
        if (pins.isEmpty()) {
            return target;
        }
        final var location = target.location();
        final var scope = glob(location.path()) ? location.parent() : location;
        if (pins.get().drafts().stream().noneMatch(draft -> scope.contains(draft.prepared().location()))) {
            return target;
        }
        return new Target(pins.get().staging(target.storage()), location, target.root());
    }

    /**
     * {@code target}, a file read, as the transaction log has it: over the staged write of a committed transaction
     * not yet applied to it, which its commit moves there, so a read in the window between sees it written, as a
     * lake table's read does ({@link Followed}). Otherwise, an undecided transaction's file included, as it is. For a
     * read alone: the view keeps nothing written through it.
     *
     * @param target the file
     * @return the file as a read sees it
     */
    public static Target followed(final Target target) {
        final var current = Followed.current();
        if (current.isEmpty()) {
            return target;
        }
        final var seen = Malformed.unwrap(current.get().seen(target.location()));
        if (seen.isEmpty() || !"file".equals(seen.get().entry().get("kind")) || !seen.get().committed()) {
            return target;
        }
        final var prepared = Malformed.unwrap(target.storage().resume(seen.get().token()));
        return new Target(new Staging(target.storage(), (String) seen.get().token().get("id"), () -> List.of(
                prepared), ignored -> {
                }), target.location(), target.root());
    }

    private static <T> Result<T, ErrorDetails> deny(final String text, final String why) {
        return Result.fail(Kind.DENIED, "Access denied: \"" + text + "\" " + why
                + " (mount its storage, or set allowExternalPaths to reach outside a mount root)");
    }

    /**
     * Whether {@code target} is a file, a directory, or a table a table format holds, for {@link #register}. On a
     * storage whose directories are prefixes, a location that is no object is a directory when it holds an entry.
     *
     * @param target  the resolved location
     * @param text    the path as the caller wrote it, for the message
     * @param options the engine's settings, whose formats are asked
     * @return Ok, or an Err of kind MISSING {@code File not found: path}, or the failure to look
     */
    public static Result<Void, ErrorDetails> exists(final Target target, final String text,
            final EngineOptions options) {
        final var found = Malformed.unwrap(target.storage().stat(target.location()));
        final var yes = found.isPresent()
                || Malformed.unwrap(options.formats().table(target.storage(), target.location()))
                || Malformed.unwrap(plain(target, options));
        return yes ? Result.ok(null) : Result.fail(Kind.MISSING, "File not found: " + text);
    }

    /**
     * Register the file at {@code target} in {@code catalog} as {@code key}. When its format finds a schema cheaply,
     * the catalog holds an empty table of that schema and a {@link Catalog.Source} that scans the file each time a
     * query reads it; otherwise the file is read whole, under the library's caps. A directory's source keeps the
     * {@link DatasetScan} opened now, so its listing and schema stay those found now: a file added later is seen once
     * the directory is registered again. A source is shared by every scan of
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
        return read(key, target, label, () -> open(target, options));
    }

    /**
     * As {@link #read(String, Target, String, EngineOptions)}, the scan opened by {@code opener}, as a table
     * function opens it in its format.
     *
     * @param key    the table's name or file key
     * @param target the resolved file
     * @param label  the name of the table, for display
     * @param opener opens the scan, now and, for a scan other than a dataset's, at each query
     * @return the change, or the opener's Err
     */
    public static Result<Consumer<Catalog>, ErrorDetails> read(final String key, final Target target,
            final String label, final Supplier<Result<Scan, ErrorDetails>> opener) {
        final var scan = Malformed.unwrap(opener.get());
        final var found = Malformed.unwrap(scan.schema());
        if (found.isPresent()) {
            // The rows the metadata reports, read once; a failure is no estimate.
            final var rows = scan.rows() instanceof Ok<OptionalLong, ErrorDetails>(var count) ? count
                    : OptionalLong.empty();
            // A dataset scan keeps the listing it found; any other is opened again by each query.
            final Supplier<Result<Scan, ErrorDetails>> reopen = scan instanceof DatasetScan ? () -> Result.ok(scan)
                    : opener;
            final var source = new Catalog.Source(target.location().toString(), found.get(), reopen, rows);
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
        if (glob(target.location().path())) {
            return written(target);
        }
        final var context = context(options);
        // In a transaction the table is opened first, which pins it, so its format stages the write over the pin.
        if (Pins.current().isPresent()) {
            final var opened = options.formats().open(target.storage(), target.location(), context);
            if (!opened.ok()) {
                return opened.cast();
            }
        }
        final var evaluated = context.find(InvariantEvaluator.class).isPresent() ? context
                : context.with(new SQLInvariantEvaluator());
        return options.formats().mutations(target.storage(), target.location(), evaluated);
    }

    /**
     * The tables of the top-level entries of the directory at {@code target}, for {@code SQLEngine.attach}: each file
     * a registered format reads, named by its stem, and each subdirectory, named as it is (a table a table format
     * holds, or else a dataset), each read as {@link #read} reads it. A subdirectory named {@code key=value} is a
     * partition, not a table, and is skipped; so is a name starting with {@code .}, or with {@code _} and holding no
     * {@code =}, as the dataset reader skips it. Every entry is read
     * before any is registered, and the changes are returned in the order of the names, which are compared without
     * case, as the catalog keys them.
     *
     * @param target  the resolved directory
     * @param text    the path as the caller wrote it, for the messages
     * @param options the engine's settings
     * @return each name and the change that registers it, or an Err: MISSING for a location that is not a directory
     * or holds nothing to register, UNSUPPORTED for a table a table format holds, INVALID for two entries of one
     * name, or the reader's Err naming the entry it could not read
     */
    public static Result<SequencedMap<String, Consumer<Catalog>>, ErrorDetails> attach(final Target target,
            final String text, final EngineOptions options) {
        final var storage = target.storage();
        final var found = Malformed.unwrap(storage.stat(target.location()));
        if (found.isPresent() && !found.get().directory()) {
            return Result.fail(Kind.MISSING, text + " is not a directory");
        }
        if (Malformed.unwrap(options.formats().table(storage, target.location()))) {
            return Result.fail(Kind.UNSUPPORTED, text + " is a table: use register");
        }
        final List<Entry> entries;
        try (var listed = storage.list(target.location())) {
            entries = listed.map(Malformed::unwrap).sorted(Comparator.comparing(entry -> entry.location().name()))
                    .toList();
        }
        if (found.isEmpty() && entries.isEmpty()) {
            return Result.fail(Kind.MISSING, text + " is not a directory");
        }
        // Each table's name, without case, and the entry it came from.
        final var named = new LinkedHashMap<String, Entry>();
        final var spelled = new HashMap<String, String>();
        for (final var entry : entries) {
            final var name = entry.location().name();
            if (name.startsWith(".") || name.startsWith("_") && !name.contains("=")) {
                continue;
            }
            // A key=value directory is a partition of this directory's dataset, not a table of its own.
            final var dot = name.lastIndexOf('.');
            if (entry.directory() ? name.contains("=") : dot <= 0 || !options.formats().extensions().contains(
                    name.substring(dot + 1).toLowerCase(Locale.ROOT))) {
                continue;
            }
            final var table = entry.directory() ? name : name.substring(0, dot);
            final var key = table.toLowerCase(Locale.ROOT);
            final var other = named.putIfAbsent(key, entry);
            if (other != null) {
                return Result.fail(Kind.INVALID, "Two entries of " + text + " give the table name \"" + key + "\": "
                        + other.location().name() + " and " + name);
            }
            spelled.put(key, table);
        }
        if (named.isEmpty()) {
            return Result.fail(Kind.MISSING, text + " holds no file or directory to register");
        }
        final var out = new LinkedHashMap<String, Consumer<Catalog>>();
        for (final var each : named.entrySet()) {
            final var table = spelled.get(each.getKey());
            final var location = each.getValue().location();
            // A read propagates its failure as Malformed, caught here so the message can name the entry.
            final var change = Malformed
                    .capture(() -> read(table, new Target(storage, location, target.root()), table, options))
                    .then(result -> result);
            if (!(change instanceof Ok<Consumer<Catalog>, ErrorDetails>(var value))) {
                return Result.fail(change.error().kind(), "Cannot attach " + location.name() + ": "
                        + change.error().message(), change.error().cause());
            }
            out.put(table, value);
        }
        return Result.ok(out);
    }

    /**
     * Create a table of {@code rows} at {@code target}, which no table format holds, through the default writer
     * (Delta), as {@link Formats#mutations} gives it for such a location: only at a missing path or an empty directory.
     *
     * @param target  the resolved location
     * @param rows    the rows, whose schema the table takes
     * @param options the engine's settings
     * @return the version written, or an Err of kind UNSUPPORTED for a location that holds files, or the writer's
     * failure
     */
    public static Result<OptionalLong, ErrorDetails> create(final Target target, final Table rows,
            final EngineOptions options) {
        if (glob(target.location().path())) {
            return written(target);
        }
        final var vacant = vacant(target);
        if (!(vacant instanceof Ok<Boolean, ErrorDetails>(var yes))) {
            return vacant.cast();
        }
        if (!yes) {
            return Result.fail(Kind.UNSUPPORTED, "Cannot create a table at " + target.location()
                    + ": it holds files that no table format holds");
        }
        return mutations(target, options).then(mutations -> mutations.insert(rows));
    }

    /**
     * Whether {@code path} holds a wildcard, {@code *} or {@code ?}, which the dataset reader reads as a glob.
     */
    private static boolean glob(final String path) {
        return path.indexOf('*') >= 0 || path.indexOf('?') >= 0;
    }

    private static <T> Result<T, ErrorDetails> written(final Target target) {
        return Result.fail(Kind.INVALID, "A glob cannot be written: " + target.location());
    }

    /**
     * Whether {@code target} holds nothing: no object, and no entry below it.
     */
    private static Result<Boolean, ErrorDetails> vacant(final Target target) {
        final var entry = target.storage().stat(target.location());
        if (!(entry instanceof Ok(var found))) {
            return entry.cast();
        }
        if (found.isPresent() && !found.get().directory()) {
            return Result.ok(false);
        }
        try (var children = target.storage().list(target.location())) {
            return children.findFirst().<Result<Boolean, ErrorDetails>>map(child -> child.map(_ -> false))
                    .orElseGet(() -> Result.ok(true));
        }
    }

    /**
     * The scan of {@code target}: a dataset scan of a directory no table format holds, whose files the engine's
     * formats read, and otherwise the scan the engine's formats give; a CSV file is read under its sniffed dialect.
     */
    private static Result<Scan, ErrorDetails> open(final Target given, final EngineOptions options) {
        final var target = followed(given);
        // A CSV file is sniffed for its dialect and header; a glob's or a directory's first is, for them all.
        return plain(target, options).then(yes -> yes
                ? Result.ok(DatasetScan.builder(target.storage(), target.location()).root(target.root())
                        .options(DatasetOptions.builder().formats(Sniffing.of(options.formats(), Sniffing.first(
                                target.storage(), target.location(), options.formats(), target.root()))).build())
                        .build())
                : Sniffing.of(options.formats(), null).open(target.storage(), target.location(), context(options)));
    }

    /**
     * Whether {@code target} is a directory or a glob that no table format holds: one {@link Storage#stat} reports, a
     * path holding a wildcard that is no object, or, on a storage whose directories are prefixes, a location that is
     * no object but holds at least one entry.
     */
    private static Result<Boolean, ErrorDetails> plain(final Target target, final EngineOptions options) {
        final var storage = target.storage();
        final var location = target.location();
        final var entry = storage.stat(location);
        if (!(entry instanceof Ok(var found))) {
            return entry.cast();
        }
        if (found.isPresent() && !found.get().directory()) {
            return Result.ok(false);
        }
        final var table = options.formats().table(storage, location);
        if (!(table instanceof Ok<Boolean, ErrorDetails>(var held)) || held) {
            return table.map(_ -> false);
        }
        if (found.isPresent() || glob(location.path())) {
            return Result.ok(true);
        }
        try (var children = storage.list(location)) {
            return children.findFirst().<Result<Boolean, ErrorDetails>>map(child -> child.map(_ -> true))
                    .orElseGet(() -> Result.ok(false));
        }
    }

    /**
     * The engine's context, holding {@link External} when the engine allows external paths, so a table's log or
     * metadata may name files outside its root, for both its scans and its writes.
     */
    static Context context(final EngineOptions options) {
        return options.external() ? options.context().with(new External()) : options.context();
    }

    /**
     * A location on a mounted storage.
     *
     * @param storage  the mounted storage
     * @param location the location on it
     * @param root     the mount's root, above which no table is looked for; null when a path may reach outside it
     */
    public record Target(Storage storage, Location location, Location root) {

        /**
         * Checks the components.
         *
         * @param storage  the storage
         * @param location the location
         * @param root     the mount's root, or null
         */
        public Target {
            Objects.requireNonNull(storage, "storage");
            Objects.requireNonNull(location, "location");
        }

        /**
         * A location with no mount root: a table is looked for up to the top of the storage.
         *
         * @param storage  the storage
         * @param location the location
         */
        public Target(final Storage storage, final Location location) {
            this(storage, location, null);
        }
    }
}
