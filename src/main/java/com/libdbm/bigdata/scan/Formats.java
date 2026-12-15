package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.OptionalInt;
import java.util.ServiceLoader;
import java.util.Set;

/**
 * The registry of {@link Format}s: the one place a format is chosen for a location, so every entry point (SQL scans,
 * DML, datasets, the DataFrame API) agrees on which formats exist and on what an unknown one does. Immutable.
 */
public final class Formats {

    /**
     * The format that creates a table where none exists, so a table can be made at an empty location (in SQL, by
     * {@code CREATE TABLE 'path' AS}, or by an {@code INSERT} with {@code EngineOptions.create}).
     */
    private static final String WRITER = "delta";

    /**
     * The installed registry once it has loaded, or null before, so the providers load once.
     */
    private static volatile Formats installed;

    private final List<Format> formats;

    private Formats(final List<Format> formats) {
        this.formats = formats;
    }

    /**
     * Every format the library provides, found by {@link ServiceLoader} at the first call and shared after it, so a
     * caller that asks at each read loads the providers once. Throws {@code ServiceConfigurationError} for a
     * provider that fails to load, at every call until one loads them.
     *
     * <p>The order is the order of the module's {@code provides} clause (and of its {@code META-INF/services} file),
     * which lists Delta before Iceberg: a Delta table written with UniForm carries Iceberg metadata as well, and is
     * read as the Delta table it is. A test pins the order.
     *
     * @return the registry, in the order the service loader finds them
     */
    public static Formats installed() {
        var found = installed;
        if (found == null) {
            synchronized (Formats.class) {
                found = installed;
                if (found == null) {
                    found = of(ServiceLoader.load(Format.class, Formats.class.getClassLoader()).stream()
                            .map(ServiceLoader.Provider::get).map(format -> format).toList());
                    installed = found;
                }
            }
        }
        return found;
    }

    /**
     * A registry of exactly {@code formats}. Table formats are asked in this order, so a format whose tables another
     * format can also read (Delta, whose UniForm tables carry Iceberg metadata) comes first. Throws
     * {@link IllegalArgumentException} when two formats share a name or an extension, or an extension is not lower
     * case.
     *
     * @param formats the formats, in order
     * @return the registry
     */
    public static Formats of(final List<Format> formats) {
        final var names = new HashSet<String>();
        final var extensions = new HashMap<String, String>();
        for (final var format : formats) {
            if (!names.add(format.name())) {
                throw new IllegalArgumentException("Two formats are named " + format.name());
            }
            for (final var extension : format.extensions()) {
                if (!extension.equals(extension.toLowerCase(Locale.ROOT))) {
                    throw new IllegalArgumentException("The " + format.name() + " extension " + extension
                            + " is not lower case");
                }
                final var other = extensions.put(extension, format.name());
                if (other != null) {
                    throw new IllegalArgumentException("Both " + other + " and " + format.name() + " read ."
                            + extension);
                }
            }
        }
        return new Formats(List.copyOf(formats));
    }

    /**
     * These formats with {@code format} in place of the one of its name, or added last when none has it. Throws
     * {@link IllegalArgumentException} as {@link #of} does.
     *
     * @param format the format
     * @return the registry; this one is unchanged
     */
    public Formats with(final Format format) {
        final var list = new ArrayList<Format>(formats.size() + 1);
        var placed = false;
        for (final var other : formats) {
            final var same = other.name().equals(format.name());
            list.add(same ? format : other);
            placed |= same;
        }
        if (!placed) {
            list.add(format);
        }
        return of(list);
    }

    /**
     * The names of the registered formats.
     *
     * @return the names, in order
     */
    public List<String> names() {
        return formats.stream().map(Format::name).toList();
    }

    /**
     * A scan of {@code location}: a table that a table format holds, when {@code location} is a directory or not an
     * object, and otherwise the file format of its extension (the text after the last dot, without case; a name
     * without a dot has none).
     *
     * @param storage  where the location is
     * @param location the file or table root
     * @param context  what the caller passed for particular formats
     * @return the scan, or an Err of kind UNSUPPORTED for an extension no format reads, or the failure to look
     */
    public Result<Scan, ErrorDetails> open(final Storage storage, final Location location, final Context context) {
        final var entry = storage.stat(location);
        if (!(entry instanceof Ok(var found))) {
            return entry.cast();
        }
        // A file is never a table, so only a directory, or a location that is not an object, is probed.
        if (found.isEmpty() || found.get().directory()) {
            final var table = holder(storage, location);
            if (!(table instanceof Ok<Format, ErrorDetails>(var format))) {
                return table.cast();
            }
            if (format != null) {
                return format.open(storage, location, context);
            }
        }
        return file(storage, location, context);
    }

    /**
     * A scan of the file at {@code location} by the file format of its extension (the text after the last dot,
     * without case), with no {@link Storage#stat} and no table probe: for a location a listing found to be a file.
     *
     * @param storage  where the file is
     * @param location the file
     * @param context  what the caller passed for particular formats
     * @return the scan, or an Err of kind UNSUPPORTED for an extension no format reads
     */
    public Result<Scan, ErrorDetails> file(final Storage storage, final Location location, final Context context) {
        final var name = location.name();
        final var dot = name.lastIndexOf('.');
        // No dot, no extension: a file named csv, or data/parquet, is no format's.
        if (dot < 0) {
            return Result.fail(Kind.UNSUPPORTED, "Unsupported file extension: none (" + location + ")");
        }
        final var extension = name.substring(dot + 1).toLowerCase(Locale.ROOT);
        for (final var format : formats) {
            if (format.extensions().contains(extension)) {
                return format.open(storage, location, context);
            }
        }
        return Result.fail(Kind.UNSUPPORTED, "Unsupported file extension: ." + extension + " (" + location + ")");
    }

    /**
     * The file extensions the registered formats read.
     *
     * @return the lower-case extensions without the dot
     */
    public Set<String> extensions() {
        final var out = new HashSet<String>();
        for (final var format : formats) {
            out.addAll(format.extensions());
        }
        return Set.copyOf(out);
    }

    /**
     * Whether {@code location} is a table that a table format holds, which {@link #open} reads as one table.
     *
     * @param storage  where the location is
     * @param location the candidate table root
     * @return whether a table format holds it, or the failure to look
     */
    public Result<Boolean, ErrorDetails> table(final Storage storage, final Location location) {
        return holder(storage, location).map(format -> format != null);
    }

    /**
     * Where a listed object lies inside a table, by the first format that places it in one ({@link Format#depth}).
     *
     * @param names the object's names below a directory, in order, its own name last
     * @return how many leading names are the table's root, or empty when it lies in no table
     */
    public OptionalInt depth(final List<String> names) {
        for (final var format : formats) {
            final var depth = format.depth(names);
            if (depth.isPresent()) {
                return depth;
            }
        }
        return OptionalInt.empty();
    }

    /**
     * Whether a child named {@code name} in a directory's level listing marks the directory as possibly a table of a
     * registered format ({@link Format#marker}), so that {@link #table} is worth asking.
     *
     * @param name the child's name
     * @return whether a format's marker has that name
     */
    public boolean marks(final String name) {
        for (final var format : formats) {
            if (format.marker().filter(name::equals).isPresent()) {
                return true;
            }
        }
        return false;
    }

    /**
     * The row-level writes of the table at {@code location}: those of the table format that holds it, or else of the
     * default writer (Delta), which creates a table there.
     *
     * @param storage  where the location is
     * @param location the table root
     * @param context  what the caller passed for particular formats
     * @return the mutations, or an Err of kind UNSUPPORTED when no registered format can write there, or the failure
     * to look
     */
    public Result<Mutations, ErrorDetails> mutations(final Storage storage, final Location location,
            final Context context) {
        final var table = holder(storage, location);
        if (!(table instanceof Ok<Format, ErrorDetails>(var format))) {
            return table.cast();
        }
        final var writer = format != null ? format.mutations(storage, location, context)
                : formats.stream().filter(candidate -> candidate.name().equals(WRITER)).findFirst()
                        .flatMap(candidate -> candidate.mutations(storage, location, context));
        return writer.<Result<Mutations, ErrorDetails>>map(Result::ok).orElseGet(() -> Result.fail(Kind.UNSUPPORTED,
                "No registered format can write rows at " + location));
    }

    /**
     * The first format that holds {@code location}, or null when none does.
     */
    private Result<Format, ErrorDetails> holder(final Storage storage, final Location location) {
        for (final var format : formats) {
            final var held = format.holds(storage, location);
            if (!(held instanceof Ok<Boolean, ErrorDetails>(var yes))) {
                return held.cast();
            }
            if (yes) {
                return Result.ok(format);
            }
        }
        return Result.ok(null);
    }
}
