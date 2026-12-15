package com.libdbm.bigdata.format.dataset.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.Parallel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

/**
 * The files of a dataset and the directory its partitions are read below.
 * A file is a one-file dataset; a path holding {@code *}, {@code **} or {@code ?} that is not an object is a glob over
 * the levels below its first ancestor free of them; a Delta or Iceberg table at the location is one table;
 * otherwise every file below the location that a registered format reads. A file or directory whose name starts with
 * {@code .}, or with {@code _} and holds no {@code =}, is skipped, as Spark skips {@code _SUCCESS}, {@code _temporary}
 * and {@code .crc} files and reads {@code _k=v} as a partition; a table below the location holding a matched
 * file is refused, since reading its data files would read removed ones. The files are sorted by path.
 *
 * @param root    the directory partitions are read below: the location, or a glob's first ancestor free of wildcards
 * @param files   the files, sorted by path; the table root alone for a table
 * @param lengths each file's length in bytes as it was listed, in the order of {@code files}; -1 for a table root
 * @param table   whether the one file is a table root, which {@link Formats#open} reads as the table
 */
public record Listing(Location root, List<Location> files, List<Long> lengths, boolean table) {

    private static final Logger LOGGER = LoggerFactory.getLogger(Listing.class);

    /**
     * The most directories of one level of a glob listed at once: a level listing is one request on an object
     * store, which waits mostly on the network, as the footer pass's reads do.
     */
    private static final int WIDTH = 16;

    /**
     * The children of an ancestor listed before it is asked whether it is a table anyway: an object store's listing
     * page.
     */
    private static final int PAGE = 1000;

    /**
     * Copies the files and lengths.
     *
     * @param root    the directory partitions are read below
     * @param files   the files, sorted by path
     * @param lengths each file's length as listed
     * @param table   whether the one file is a table root
     */
    public Listing {
        files = List.copyOf(files);
        lengths = List.copyOf(lengths);
    }

    /**
     * A listing of {@code entries}, sorted by path, below {@code root}.
     */
    private static Listing of(final Location root, final List<Entry> entries) {
        return new Listing(root, entries.stream().map(Entry::location).toList(), entries.stream().map(Entry::size)
                .toList(), false);
    }

    /**
     * The listing of {@code location}. One stat of {@code location} tells a file from a directory or prefix; a listed
     * file is not looked at again. A directory or prefix is asked whether a table format holds it
     * ({@link Formats#table}) before it is listed. {@code **}{@code /} matches zero or more directories, a path holding
     * only {@code ?} is a glob too, and the extensions are the registry's. A glob without {@code **} is listed a level
     * at a time, so no deeper level than it names is listed, and one with {@code **} recursively below its first
     * ancestor free of wildcards; a glob skips extensions no format reads, as a directory does; a table is refused
     * only when a file the glob or directory matches is inside it; files of which no format reads one are
     * UNSUPPORTED; and the partition directories are checked ({@link Hive#check}). A level walk lists the directories
     * of each level in parallel, up to 16 at once, and asks {@link Formats#table} only of a directory below the glob's
     * root whose own listing shows a format's marker ({@link Formats#marks}) and that holds a match; a glob whose
     * root, its first ancestor free of wildcards, lists nothing and is not an object is MISSING; an underscore name
     * holding {@code =} is a partition, not hidden, and files no format reads beside files that are read are logged at
     * WARN, once a listing for each extension.
     *
     * A glob whose root, or a directory that, is a table or lies inside one is refused once it matches a file, as a
     * table below the location is: the nearest table at or above it ({@link #owner}), up to {@code root}, is named.
     *
     * @param storage  where the dataset is
     * @param location a file, a directory or prefix, or a glob
     * @param formats  the registry, whose extensions a directory lists and whose table formats place a table
     * @param root     the location above which no table is looked for (a SQL mount's root); null for the top of the
     *                 storage
     * @return the listing, or an Err of kind MISSING ({@code Dataset path not found: <location>}) for a location that
     * is not an object with nothing below it, or a glob whose root is not an object and lists nothing,
     * UNSUPPORTED ({@code Dataset <location> holds the table <directory>; read the
     * table directly or list it as its own source}) for a matched file inside a table below the listed
     * directory that no hidden name hides, or for a matched file when the glob's root or the directory is a table or
     * lies inside one, UNSUPPORTED ({@code Dataset <location> holds files, none of a
     * format the registry reads, such as <file>}) for files none of which a format reads, INVALID for a
     * malformed partition directory, or the storage's failure to look
     */
    public static Result<Listing, ErrorDetails> of(final Storage storage, final Location location,
            final Formats formats, final Location root) {
        return listed(storage, location, formats, root).then(listing -> listing.table() ? Result.ok(listing)
                : Hive.check(listing.root(), listing.files()).map(ignored -> listing));
    }

    /**
     * The listing of {@code location}, as {@link #of} gives it before its partitions are checked.
     */
    private static Result<Listing, ErrorDetails> listed(final Storage storage, final Location location,
            final Formats formats, final Location ceiling) {
        final var stat = storage.stat(location);
        if (!(stat instanceof Ok(var entry))) {
            return stat.cast();
        }
        if (entry.isPresent() && !entry.get().directory()) {
            return Result.ok(new Listing(location, List.of(location), List.of(entry.get().size()), false));
        }
        final var extensions = formats.extensions();
        if (entry.isEmpty() && glob(location.path())) {
            var directory = location;
            while (glob(directory.path())) {
                directory = directory.parent();
            }
            final var pattern = Glob.of(location.path());
            final var root = directory;
            final var names = names(location.path().substring(root.path().length()));
            final var found = new Found(new ArrayList<>(), new ArrayList<>());
            final var walked = names.stream().anyMatch(name -> name.contains("**"))
                    ? list(storage, root, formats, file -> pattern.matches(file.path()), found)
                    : walk(storage, root, names, formats, found);
            if (!(walked instanceof Ok<Boolean, ErrorDetails>(var any))) {
                return walked.cast();
            }
            final var owned = owned(storage, root, formats, ceiling, found);
            if (!owned.ok()) {
                return owned.cast();
            }
            // A root that lists nothing and is no object is missing, as a directory read's location is.
            if (!any) {
                final var there = storage.stat(root);
                if (!(there instanceof Ok(var at))) {
                    return there.cast();
                }
                if (at.isEmpty()) {
                    return Result.fail(Kind.MISSING, "Dataset path not found: " + location);
                }
            }
            return found.checked(location, extensions).map(files -> of(root, files));
        }
        final var table = formats.table(storage, location);
        if (!(table instanceof Ok<Boolean, ErrorDetails>(var held))) {
            return table.cast();
        }
        if (held) {
            return Result.ok(new Listing(location, List.of(location), List.of(-1L), true));
        }
        final var found = new Found(new ArrayList<>(), new ArrayList<>());
        final var listed = list(storage, location, formats, file -> true, found);
        if (!listed.ok()) {
            return listed.cast();
        }
        // The location is no table: one above it may be.
        final var owned = owned(storage, location.parent(), formats, ceiling, found);
        if (!owned.ok()) {
            return owned.cast();
        }
        final var checked = found.checked(location, extensions);
        if (!(checked instanceof Ok<List<Entry>, ErrorDetails>(var files))) {
            return checked.cast();
        }
        if (entry.isEmpty() && files.isEmpty()) {
            return Result.fail(Kind.MISSING, "Dataset path not found: " + location);
        }
        return Result.ok(of(location, files));
    }

    /**
     * When {@code found} holds a file, the nearest table at or above {@code directory} ({@link #owner}) added first to
     * its tables, so {@link Found#checked} refuses the files inside it, naming it.
     */
    private static Result<Void, ErrorDetails> owned(final Storage storage, final Location directory,
            final Formats formats, final Location ceiling, final Found found) {
        if (found.files().isEmpty()) {
            return Result.ok(null);
        }
        final var owner = owner(storage, directory, formats, ceiling);
        if (!(owner instanceof Ok<Optional<Location>, ErrorDetails>(var table))) {
            return owner.cast();
        }
        table.ifPresent(held -> found.tables().addFirst(held));
        return Result.ok(null);
    }

    /**
     * The nearest Delta or Iceberg table holding {@code directory}, itself included, asking each ancestor up to
     * {@code ceiling} (itself included), or to the top of the storage without one; a table above {@code ceiling} is
     * never asked of, so a confined query neither learns of one nor is refused for it. Every ancestor is asked:
     * nothing at or below one shows whether one above it is a table. On a storage other than local, an ancestor is
     * listed for its children first, and {@link Formats#table} asked only when a format's marker
     * ({@link Formats#marks}) is among them or they pass a listing page.
     *
     * @return the table, empty when none holds {@code directory}, or the storage's failure to look
     */
    private static Result<Optional<Location>, ErrorDetails> owner(final Storage storage, final Location directory,
            final Formats formats, final Location ceiling) {
        for (var at = directory; ceiling == null || ceiling.contains(at); at = at.parent()) {
            final var held = table(storage, at, formats);
            if (!(held instanceof Ok<Boolean, ErrorDetails>(var yes))) {
                return held.cast();
            }
            if (yes) {
                return Result.ok(Optional.of(at));
            }
            if (at.parent().equals(at)) {
                break;
            }
        }
        return Result.ok(Optional.empty());
    }

    /**
     * Whether {@code at} is a table a registered format holds. A local directory is asked directly: a listing of an
     * ancestor would read links and directories the dataset does not. On another storage one listing of its
     * children answers for most directories.
     */
    private static Result<Boolean, ErrorDetails> table(final Storage storage, final Location at,
            final Formats formats) {
        if (!(storage instanceof LocalStorage)) {
            var count = 0;
            var candidate = false;
            try (var entries = storage.list(at, false)) {
                for (final var iterator = entries.iterator(); iterator.hasNext() && !candidate;) {
                    final var listed = iterator.next();
                    if (!(listed instanceof Ok<Entry, ErrorDetails>(var entry))) {
                        return listed.cast();
                    }
                    candidate = entry.directory() && formats.marks(entry.location().name()) || ++count >= PAGE;
                }
            }
            if (!candidate) {
                return Result.ok(false);
            }
        }
        return formats.table(storage, at);
    }

    /**
     * The files below {@code root} that the glob's {@code names} match, into {@code found}, listed a level at a time:
     * each level's directories listed without recursion, up to {@link #WIDTH} at once, a directory
     * descended into only when its name matches the level's name, so no deeper level than the glob's is listed. A
     * directory below the root that holds a match is asked whether a table format holds it ({@link Formats#table}),
     * so a match inside a table is refused, only when its own listing shows a format's marker.
     *
     * @return whether the root's listing held any entry
     */
    private static Result<Boolean, ErrorDetails> walk(final Storage storage, final Location root,
            final List<String> names, final Formats formats, final Found found) {
        var level = List.of(root);
        var any = false;
        final var marked = new ArrayList<Location>();
        for (var index = 0; index < names.size() && !level.isEmpty(); index++) {
            final var last = index == names.size() - 1;
            final var name = Glob.of(names.get(index));
            final var listed = Parallel.map(level, directory -> level(storage, directory, name, last, formats),
                    WIDTH, null);
            if (!(listed instanceof Ok<List<Level>, ErrorDetails>(var levels))) {
                return listed.cast();
            }
            final var next = new ArrayList<Location>();
            for (var i = 0; i < levels.size(); i++) {
                final var part = levels.get(i);
                found.files().addAll(part.files());
                next.addAll(part.below());
                if (index == 0) {
                    any = part.any();
                } else if (part.marked()) {
                    marked.add(level.get(i));
                }
            }
            level = next;
        }
        for (final var directory : marked) {
            if (found.files().stream().noneMatch(file -> directory.contains(file.location()))) {
                continue;
            }
            final var table = formats.table(storage, directory);
            if (!(table instanceof Ok<Boolean, ErrorDetails>(var held))) {
                return table.cast();
            }
            if (held) {
                found.tables().add(directory);
            }
        }
        return Result.ok(any);
    }

    /**
     * One directory of a glob's level, listed without recursion: the files its last level matches, the directories
     * the next level descends into, whether its listing shows a table format's marker, and whether it held any
     * entry.
     */
    private static Result<Level, ErrorDetails> level(final Storage storage, final Location directory,
            final Glob name, final boolean last, final Formats formats) {
        final var files = new ArrayList<Entry>();
        final var below = new ArrayList<Location>();
        var marked = false;
        var any = false;
        try (var entries = storage.list(directory, false)) {
            for (final var iterator = entries.iterator(); iterator.hasNext();) {
                final var listed = iterator.next();
                if (!(listed instanceof Ok<Entry, ErrorDetails>(var entry))) {
                    return listed.cast();
                }
                any = true;
                final var child = entry.location();
                marked |= entry.directory() && formats.marks(child.name());
                if (hidden(child.name()) || !name.matches(child.name()) || entry.directory() == last) {
                    continue;
                }
                if (last) {
                    files.add(entry);
                } else {
                    below.add(child);
                }
            }
        }
        return Result.ok(new Level(files, below, marked, any));
    }

    /**
     * Whether {@code path} holds a wildcard.
     */
    private static boolean glob(final String path) {
        return path.indexOf('*') >= 0 || path.indexOf('?') >= 0;
    }

    /**
     * The files below {@code directory} that {@code match}, hidden ones skipped, into {@code found}, with the root of
     * each table below {@code directory} that no hidden name hides; whether the listing held any entry.
     */
    private static Result<Boolean, ErrorDetails> list(final Storage storage, final Location directory,
            final Formats formats, final Predicate<Location> match, final Found found) {
        var any = false;
        try (var entries = storage.list(directory, true)) {
            for (final var iterator = entries.iterator(); iterator.hasNext();) {
                final var listed = iterator.next();
                if (!(listed instanceof Ok<Entry, ErrorDetails>(var entry))) {
                    return listed.cast();
                }
                any = true;
                final var file = entry.location();
                final var names = names(directory.within(file).orElse(file.name()));
                final var depth = formats.depth(names).orElse(0);
                if (depth > 0 && names.subList(0, depth).stream().noneMatch(Listing::hidden)) {
                    final var inner = directory.child(String.join("/", names.subList(0, depth)));
                    if (!(inner instanceof Ok<Location, ErrorDetails>(var held))) {
                        return inner.cast();
                    }
                    if (!found.tables().contains(held)) {
                        found.tables().add(held);
                    }
                }
                if (names.stream().anyMatch(Listing::hidden)) {
                    continue;
                }
                if (match.test(file)) {
                    found.files().add(entry);
                }
            }
        }
        return Result.ok(any);
    }

    /**
     * The non-empty names of the {@code /}-separated {@code relative} path.
     *
     * @param relative a path below a dataset's root
     * @return its names, in order
     */
    public static List<String> names(final String relative) {
        final var out = new ArrayList<String>();
        for (final var name : relative.split("/")) {
            if (!name.isEmpty()) {
                out.add(name);
            }
        }
        return out;
    }

    /**
     * Whether {@code name} is skipped, as Spark skips it: a name starting with {@code .}, or with {@code _} and holding
     * no {@code =}, which Spark reads as a partition.
     */
    private static boolean hidden(final String name) {
        return name.startsWith(".") || name.startsWith("_") && name.indexOf('=') < 0;
    }

    /**
     * {@code file}'s extension, the text after its name's last dot in lower case, or empty when it has no dot.
     */
    private static String extension(final Location file) {
        final var name = file.name();
        final var dot = name.lastIndexOf('.');
        return dot < 0 ? "" : name.substring(dot + 1).toLowerCase(Locale.ROOT);
    }

    /**
     * Whether a registered format reads {@code file}, by the extension after its last dot.
     */
    private static boolean supported(final Location file, final Set<String> extensions) {
        return file.name().lastIndexOf('.') >= 0 && extensions.contains(extension(file));
    }

    /**
     * {@code file} opened: a table root by the table format that holds it, any other file by its extension, with no
     * stat and no table probe.
     *
     * @param formats the registry
     * @param storage where the file is
     * @param file    one of {@link #files}
     * @param context what the caller passes the format
     * @return the scan, or the failure to open it
     */
    public Result<Scan, ErrorDetails> open(final Formats formats, final Storage storage, final Location file,
            final Context context) {
        return table ? formats.open(storage, file, context) : formats.file(storage, file, context);
    }

    /**
     * The files a listing matched, hidden ones skipped, and the tables it found, by their root's names below the
     * listed directory.
     */
    private record Found(List<Entry> files, List<Location> tables) {

        /**
         * The files a registered format reads, sorted by path: UNSUPPORTED naming {@code source} and a table root for
         * a file inside a table (only a matched file is checked), and naming {@code source} and one file when
         * files were found and no format reads any.
         */
        Result<List<Entry>, ErrorDetails> checked(final Location source, final Set<String> extensions) {
            for (final var file : files) {
                for (final var table : tables) {
                    if (table.contains(file.location())) {
                        return Result.fail(Kind.UNSUPPORTED, "Dataset " + source + " holds the table " + table
                                + "; read the table directly or list it as its own source");
                    }
                }
            }
            final var kept = new ArrayList<>(files.stream().filter(file -> supported(file.location(), extensions))
                    .toList());
            kept.sort(Comparator.comparing(file -> file.location().path()));
            if (kept.isEmpty() && !files.isEmpty()) {
                final var first = files.stream().map(Entry::location).min(Comparator.comparing(Location::path))
                        .orElseThrow();
                return Result.fail(Kind.UNSUPPORTED, "Dataset " + source
                        + " holds files, none of a format the registry reads, such as " + first);
            }
            // What is skipped beside what is read is said, once for each extension, its first file named.
            final var skipped = new LinkedHashMap<String, Location>();
            files.stream().map(Entry::location).filter(file -> !supported(file, extensions))
                    .sorted(Comparator.comparing(Location::path))
                    .forEach(file -> skipped.putIfAbsent(extension(file), file));
            skipped.forEach((extension, file) -> LOGGER.warn("Dataset {} holds {}, {} no format of the registry reads;"
                    + " files of it are not read", source, file,
                    extension.isEmpty() ? "of no extension, which"
                            : "of the extension ." + extension + ", which"));
            return Result.ok(kept);
        }
    }

    /**
     * What one directory's level listing found ({@link #level}).
     */
    private record Level(List<Entry> files, List<Location> below, boolean marked, boolean any) {
    }
}
