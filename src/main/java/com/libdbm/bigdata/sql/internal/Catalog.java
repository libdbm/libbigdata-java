package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.core.internal.Profiled;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.internal.Pins;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * The tables, lazy file sources, views and registered frames a query can name. A table name matches in any case; a
 * {@link #key file key} matches exactly. Its methods are synchronized, so a registration from another thread never
 * tears a lookup.
 */
public final class Catalog {

    private final Layer<Table> tables = new Layer<>();
    private final Layer<Source> sources = new Layer<>();
    // Persistent view definitions (the unplanned CREATE VIEW tree). Unlike CTEs and temporary file tables, views
    // survive across statements until dropped.
    private final Layer<Statement.CreateView> views = new Layer<>();
    // Registered frames, read as views: each builds its plan afresh for every reference.
    private final Layer<Frame> frames = new Layer<>();
    // The catalog this one overlays, or null for the engine's own.
    private final Catalog parent;
    // Whether this is a transaction's overlay, which pins each name at its first use; a statement's overlay of one
    // only passes its lookups on.
    private final boolean pinning;
    // The engine's catalog: each name's version, bumped by every change to it.
    private final Map<String, Long> versions = new HashMap<>();
    // A transaction's overlay: the parent's entries of each name, as they were at its first use.
    private final Map<String, Entry> pins = new HashMap<>();
    // A transaction's overlay: the parent's version of each name at its first use; file keys are left out.
    private final Map<String, Long> seen = new LinkedHashMap<>();
    // The lake tables the transaction has pinned; null outside a transaction.
    private final Pins lakes;
    // The engine's catalog: the names a transaction whose decision is not known changed, with that transaction.
    private final Map<String, String> held = new HashMap<>();

    /**
     * An empty catalog.
     */
    public Catalog() {
        this(null, false);
    }

    private Catalog(final Catalog parent, final boolean pinning) {
        this.parent = parent;
        this.pinning = pinning;
        this.lakes = pinning ? new Pins() : parent != null ? parent.lakes : null;
    }

    /**
     * The catalog key of the file table read from {@code path}. A path matches exactly (on a
     * case-sensitive file system {@code A.csv} and {@code a.csv} are two files), where a table name matches in any
     * case; the leading NUL cannot begin a table name, so the two never meet.
     *
     * @param path the file's path as the query wrote it
     * @return the key
     */
    public static String key(final String path) {
        return "\u0000" + path;
    }

    // A file key as it is, a table name in lower case.
    private static String normal(final String name) {
        return name.startsWith("\u0000") ? name : name.toLowerCase(Locale.ROOT);
    }

    private static boolean file(final String key) {
        return key.startsWith("\u0000");
    }

    /**
     * A transaction's catalog over this one, the engine's: what it registers or removes stays in it until
     * {@link #apply}, and each name is read, the first time it is used, as this catalog holds it then.
     *
     * @return the overlay
     */
    public Catalog overlay() {
        return new Catalog(this, true);
    }

    /**
     * A catalog holding what this one holds now, for one statement's scope: what the copy registers or removes (a
     * file the statement reads, a CTE or view it reads more than once) leaves this catalog as it is, and what is
     * registered here later is not seen there. The copy of a transaction's overlay reads through it, so its names
     * are pinned as the transaction's.
     *
     * @return the copy
     */
    public synchronized Catalog copy() {
        if (parent != null) {
            return new Catalog(this, false);
        }
        final var copy = new Catalog();
        copy.held.putAll(held);
        copy.tables.entries.putAll(tables.entries);
        copy.sources.entries.putAll(sources.entries);
        copy.views.entries.putAll(views.entries);
        copy.frames.entries.putAll(frames.entries);
        return copy;
    }

    /**
     * Register (or replace) a table.
     *
     * @param name  the table's name
     * @param table the table
     */
    public synchronized void register(final String name, final Table table) {
        put(tables, normal(name), table);
    }

    /**
     * Register (or replace) a lazy file source.
     *
     * @param name   the source's name or file key
     * @param source the source
     */
    public synchronized void register(final String name, final Source source) {
        put(sources, normal(name), source);
    }

    /**
     * Register (or replace) a persistent view definition.
     *
     * @param name       the view's name
     * @param definition the unplanned CREATE VIEW statement
     */
    public synchronized void register(final String name, final Statement.CreateView definition) {
        put(views, normal(name), definition);
    }

    /**
     * Register (or replace) a frame read as a view.
     *
     * @param name  the frame's name
     * @param frame the frame
     */
    public synchronized void register(final String name, final Frame frame) {
        put(frames, normal(name), frame);
    }

    /**
     * The table registered as {@code name}.
     *
     * @param name the table's name, in any case, or a file key
     * @return the table, or empty when there is none
     */
    public synchronized Optional<Table> table(final String name) {
        return find(tables, normal(name), Entry::table, Catalog::table);
    }

    /**
     * The lazy source registered as {@code name}.
     *
     * @param name the source's name, in any case, or a file key
     * @return the source, or empty when {@code name} is not a lazy source
     */
    public synchronized Optional<Source> source(final String name) {
        return find(sources, normal(name), Entry::source, Catalog::source);
    }

    /**
     * The view registered as {@code name}.
     *
     * @param name the view's name, in any case
     * @return the definition, or empty when there is none
     */
    public synchronized Optional<Statement.CreateView> view(final String name) {
        return find(views, normal(name), Entry::view, Catalog::view);
    }

    /**
     * The frame registered as {@code name}.
     *
     * @param name the frame's name, in any case
     * @return the frame, or empty when there is none
     */
    public synchronized Optional<Frame> frame(final String name) {
        return find(frames, normal(name), Entry::frame, Catalog::frame);
    }

    /**
     * Remove a table.
     *
     * @param name the table's name, in any case, or a file key
     */
    public synchronized void removeTable(final String name) {
        remove(tables, normal(name));
    }

    /**
     * Remove a lazy source.
     *
     * @param name the source's name, in any case, or a file key
     */
    public synchronized void removeSource(final String name) {
        remove(sources, normal(name));
    }

    /**
     * Remove a view definition.
     *
     * @param name the view's name, in any case
     */
    public synchronized void removeView(final String name) {
        remove(views, normal(name));
    }

    /**
     * Remove a frame.
     *
     * @param name the frame's name, in any case
     */
    public synchronized void removeFrame(final String name) {
        remove(frames, normal(name));
    }

    /**
     * The names of the tables, in registration order; an overlay's own after its parent's, without those it removed.
     *
     * @return the keys of the tables: names in lower case, file keys as they are
     */
    public synchronized List<String> names() {
        return List.copyOf(tables().keySet());
    }

    /**
     * Every table, by key.
     *
     * @return an unmodifiable copy, in registration order
     */
    public synchronized Map<String, Table> tables() {
        final var all = new LinkedHashMap<String, Table>();
        if (parent != null) {
            parent.tables().forEach((key, table) -> {
                if (!tables.removed.contains(key)) {
                    // A listing pins nothing: a name pinned already lists as pinned.
                    final var pinned = pins.get(key);
                    all.put(key, pinning && pinned != null ? pinned.table() : table);
                }
            });
            all.values().removeIf(Objects::isNull);
        }
        all.putAll(tables.entries);
        return Collections.unmodifiableMap(all);
    }

    /**
     * The lake tables the transaction has pinned, which its statements read and write through.
     *
     * @return the pins, or null outside a transaction
     */
    public Pins lakes() {
        return lakes;
    }

    /**
     * Whether this is a transaction's catalog, or a statement's copy of one.
     *
     * @return whether it is
     */
    public boolean transactional() {
        return parent != null;
    }

    /**
     * The version of {@code name} in the engine's catalog: 0 until it is first changed, then one more at each change.
     *
     * @param name the name, in any case
     * @return the version
     */
    public synchronized long version(final String name) {
        return versions.getOrDefault(normal(name), 0L);
    }

    /**
     * The names a transaction's overlay has read or changed, file keys left out.
     *
     * @return the names, in the order first used
     */
    public synchronized List<String> seen() {
        return List.copyOf(seen.keySet());
    }

    /**
     * The first name a transaction's overlay read or changed that its parent has changed since.
     *
     * @return the name, or empty when none has changed
     */
    public Optional<String> stale() {
        // This catalog, then its parent, as every lookup that pins takes them.
        synchronized (this) {
            synchronized (parent) {
                return seen.entrySet().stream().filter(entry -> parent.version(entry.getKey()) != entry.getValue())
                        .map(Map.Entry::getKey).findFirst();
            }
        }
    }

    /**
     * Whether a transaction's overlay has changed a name, file keys left out.
     *
     * @return whether it has
     */
    public synchronized boolean changed() {
        return Stream.of(tables, sources, views, frames).anyMatch(Layer::changed);
    }

    /**
     * The names a transaction's overlay changed, file keys left out.
     *
     * @return the names
     */
    public synchronized Set<String> touched() {
        final var names = new HashSet<String>();
        Stream.of(tables, sources, views, frames).forEach(layer -> Stream.concat(layer.entries.keySet().stream(),
                layer.removed.stream()).filter(key -> !file(key)).forEach(names::add));
        return names;
    }

    /**
     * Hold {@code names} in the engine's catalog for transaction {@code id}, whose decision is not known: using or
     * changing one fails with INDETERMINATE until {@link #release}.
     *
     * @param names the names
     * @param id    the transaction
     */
    public synchronized void hold(final Set<String> names, final String id) {
        names.forEach(name -> held.put(normal(name), id));
    }

    /**
     * Release the names held for transaction {@code id}.
     *
     * @param id the transaction
     */
    public synchronized void release(final String id) {
        held.values().removeIf(id::equals);
    }

    /**
     * Fails with INDETERMINATE when {@code key} is held.
     */
    private void free(final String key) {
        final var id = held.get(key);
        if (id != null) {
            throw new Malformed(new ErrorDetails(Kind.INDETERMINATE, "\"" + key + "\" was changed by transaction "
                    + id + ", whose outcome is not known yet; SQLEngine.recover settles it"));
        }
    }

    /**
     * Make a transaction's changes its parent's, as one change: what it removed, then what it registered.
     */
    public void apply() {
        synchronized (this) {
            synchronized (parent) {
                // A held name fails the whole change before any of it is made.
                touched().forEach(parent::free);
                tables.removed.forEach(parent::removeTable);
                sources.removed.forEach(parent::removeSource);
                views.removed.forEach(parent::removeView);
                frames.removed.forEach(parent::removeFrame);
                tables.entries.forEach(parent::register);
                sources.entries.forEach(parent::register);
                views.entries.forEach(parent::register);
                frames.entries.forEach(parent::register);
            }
        }
    }

    private <V> void put(final Layer<V> layer, final String key, final V value) {
        free(key);
        saw(key);
        layer.entries.put(key, value);
        layer.removed.remove(key);
        changed(key);
    }

    private <V> void remove(final Layer<V> layer, final String key) {
        free(key);
        saw(key);
        layer.entries.remove(key);
        if (parent != null) {
            layer.removed.add(key);
        }
        changed(key);
    }

    /**
     * Bump the version of {@code key} in the engine's catalog.
     */
    private void changed(final String key) {
        if (parent == null) {
            versions.merge(key, 1L, Long::sum);
        }
    }

    /**
     * Record that a transaction's overlay used {@code key}, pinning it.
     */
    private void saw(final String key) {
        if (pinning) {
            pin(key);
        }
    }

    /**
     * The parent's entries of {@code key} as they were at its first use here.
     */
    private Entry pin(final String key) {
        return pins.computeIfAbsent(key, name -> {
            synchronized (parent) {
                if (!file(name)) {
                    seen.putIfAbsent(name, parent.version(name));
                }
                return new Entry(parent.table(name).orElse(null), parent.source(name).orElse(null), parent.view(name)
                        .orElse(null), parent.frame(name).orElse(null));
            }
        });
    }

    private <V> Optional<V> find(final Layer<V> layer, final String key, final Function<Entry, V> pinned,
            final BiFunction<Catalog, String, Optional<V>> lookup) {
        free(key);
        if (layer.entries.containsKey(key)) {
            return Optional.of(layer.entries.get(key));
        }
        if (parent == null || layer.removed.contains(key)) {
            return Optional.empty();
        }
        return pinning ? Optional.ofNullable(pinned.apply(pin(key))) : lookup.apply(parent, key);
    }

    /**
     * One kind of entry: those registered here, and in an overlay those its parent holds that were removed here.
     */
    private static final class Layer<V> {

        private final Map<String, V> entries = new LinkedHashMap<>();
        private final Set<String> removed = new HashSet<>();

        boolean changed() {
            return Stream.concat(entries.keySet().stream(), removed.stream()).anyMatch(key -> !file(key));
        }
    }

    /**
     * The entries of one name, each null when there is none.
     */
    private record Entry(Table table, Source source, Statement.CreateView view, Frame frame) {
    }

    /**
     * A file-backed table read lazily (streamed by the scan operator) instead of materialized up front.
     * Shared by every scan of the file, so it carries no filter; a pushed filter belongs to one
     * scan node.
     *
     * @param path     the file's location, for messages
     * @param schema   the file's schema
     * @param open     opens the scan of the file each time it is read
     * @param rows     the rows the file's metadata reports ({@link Scan#rows}), read once when the source is made, or
     *                 empty
     * @param profiles what the file's metadata says of a column ({@link Profiled}), by its name: each read once, when
     *                 a planner first asks
     */
    public record Source(String path, Schema schema, Supplier<Result<Scan, ErrorDetails>> open, OptionalLong rows,
            Function<String, Profile> profiles) {

        /**
         * Checks the components.
         *
         * @param path     the file's location
         * @param schema   the file's schema
         * @param open     opens the scan
         * @param rows     the rows the metadata reports, or empty
         * @param profiles each column's profile
         */
        public Source {
            Objects.requireNonNull(path, "path");
            Objects.requireNonNull(schema, "schema");
            Objects.requireNonNull(open, "open");
            Objects.requireNonNull(rows, "rows");
            Objects.requireNonNull(profiles, "profiles");
        }

        /**
         * A source whose rows the metadata reports, its columns profiled from a scan {@code open} opens, each once.
         *
         * @param path   the file's location
         * @param schema the file's schema
         * @param open   opens the scan
         * @param rows   the rows the metadata reports, or empty
         */
        public Source(final String path, final Schema schema, final Supplier<Result<Scan, ErrorDetails>> open,
                final OptionalLong rows) {
            this(path, schema, open, rows, profiler(open));
        }

        /**
         * A source whose rows are not known.
         *
         * @param path   the file's location
         * @param schema the file's schema
         * @param open   opens the scan
         */
        public Source(final String path, final Schema schema, final Supplier<Result<Scan, ErrorDetails>> open) {
            this(path, schema, open, OptionalLong.empty());
        }

        /**
         * Each column's profile from a scan {@code open} opens, read once a column; a failure profiles nothing.
         */
        private static Function<String, Profile> profiler(final Supplier<Result<Scan, ErrorDetails>> open) {
            final var known = new ConcurrentHashMap<String, Profile>();
            return column -> known.computeIfAbsent(column,
                    name -> open.get() instanceof Ok<Scan, ErrorDetails>(var scan) && scan instanceof Profiled profiled
                            ? profiled.profile(name) : Profile.NONE);
        }
    }

    /**
     * A registered frame, read as a view.
     *
     * @param plan     builds the frame's logical plan, registering its sources in the catalog it is given (the frame's
     *                 own), or gives the Err of an operation that cannot be lowered
     * @param maxRows  the most rows a result read from the frame may hold, or null for no cap
     * @param maxBytes the most bytes a result read from the frame may hold, or null for no cap
     */
    public record Frame(Function<Catalog, Result<LogicalPlan, ErrorDetails>> plan, Long maxRows, Long maxBytes) {

        /**
         * Checks the plan.
         *
         * @param plan     builds the frame's logical plan
         * @param maxRows  the row cap, or null
         * @param maxBytes the byte cap, or null
         */
        public Frame {
            Objects.requireNonNull(plan, "plan");
        }
    }
}
