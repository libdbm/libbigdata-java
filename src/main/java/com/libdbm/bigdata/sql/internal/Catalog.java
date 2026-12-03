package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Profile;
import com.libdbm.bigdata.core.internal.Profiled;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.parser.Statement;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The tables, lazy file sources, views and registered frames a query can name. A table name matches in any case; a
 * {@link #key file key} matches exactly. Its methods are synchronized, so a registration from another thread never
 * tears a lookup.
 */
public final class Catalog {

    private final Map<String, Table> tables = new LinkedHashMap<>();
    private final Map<String, Source> sources = new LinkedHashMap<>();
    // Persistent view definitions (the unplanned CREATE VIEW tree). Unlike CTEs and temporary file tables, views
    // survive across statements until dropped.
    private final Map<String, Statement.CreateView> views = new LinkedHashMap<>();
    // Registered frames, read as views: each builds its plan afresh for every reference.
    private final Map<String, Frame> frames = new LinkedHashMap<>();

    /**
     * An empty catalog.
     */
    public Catalog() {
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

    /**
     * A catalog holding what this one holds now, for one statement's scope: what the copy registers or removes (a
     * file the statement reads, a CTE or view it reads more than once) leaves this catalog as it is, and what is
     * registered here later is not seen there.
     *
     * @return the copy
     */
    public synchronized Catalog copy() {
        final var copy = new Catalog();
        copy.tables.putAll(tables);
        copy.sources.putAll(sources);
        copy.views.putAll(views);
        copy.frames.putAll(frames);
        return copy;
    }

    /**
     * Register (or replace) a table.
     *
     * @param name  the table's name
     * @param table the table
     */
    public synchronized void register(final String name, final Table table) {
        tables.put(normal(name), table);
    }

    /**
     * Register (or replace) a lazy file source.
     *
     * @param name   the source's name or file key
     * @param source the source
     */
    public synchronized void register(final String name, final Source source) {
        sources.put(normal(name), source);
    }

    /**
     * Register (or replace) a persistent view definition.
     *
     * @param name       the view's name
     * @param definition the unplanned CREATE VIEW statement
     */
    public synchronized void register(final String name, final Statement.CreateView definition) {
        views.put(normal(name), definition);
    }

    /**
     * Register (or replace) a frame read as a view.
     *
     * @param name  the frame's name
     * @param frame the frame
     */
    public synchronized void register(final String name, final Frame frame) {
        frames.put(normal(name), frame);
    }

    /**
     * The table registered as {@code name}.
     *
     * @param name the table's name, in any case, or a file key
     * @return the table, or empty when there is none
     */
    public synchronized Optional<Table> table(final String name) {
        return Optional.ofNullable(tables.get(normal(name)));
    }

    /**
     * The lazy source registered as {@code name}.
     *
     * @param name the source's name, in any case, or a file key
     * @return the source, or empty when {@code name} is not a lazy source
     */
    public synchronized Optional<Source> source(final String name) {
        return Optional.ofNullable(sources.get(normal(name)));
    }

    /**
     * The view registered as {@code name}.
     *
     * @param name the view's name, in any case
     * @return the definition, or empty when there is none
     */
    public synchronized Optional<Statement.CreateView> view(final String name) {
        return Optional.ofNullable(views.get(normal(name)));
    }

    /**
     * The frame registered as {@code name}.
     *
     * @param name the frame's name, in any case
     * @return the frame, or empty when there is none
     */
    public synchronized Optional<Frame> frame(final String name) {
        return Optional.ofNullable(frames.get(normal(name)));
    }

    /**
     * Remove a table.
     *
     * @param name the table's name, in any case, or a file key
     */
    public synchronized void removeTable(final String name) {
        tables.remove(normal(name));
    }

    /**
     * Remove a lazy source.
     *
     * @param name the source's name, in any case, or a file key
     */
    public synchronized void removeSource(final String name) {
        sources.remove(normal(name));
    }

    /**
     * Remove a view definition.
     *
     * @param name the view's name, in any case
     */
    public synchronized void removeView(final String name) {
        views.remove(normal(name));
    }

    /**
     * Remove a frame.
     *
     * @param name the frame's name, in any case
     */
    public synchronized void removeFrame(final String name) {
        frames.remove(normal(name));
    }

    /**
     * The names of the tables, in registration order.
     *
     * @return the keys of the tables: names in lower case, file keys as they are
     */
    public synchronized List<String> names() {
        return List.copyOf(tables.keySet());
    }

    /**
     * Every table, by key.
     *
     * @return an unmodifiable copy, in registration order
     */
    public synchronized Map<String, Table> tables() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(tables));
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
