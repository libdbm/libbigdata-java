package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.storage.internal.Checks;
import com.libdbm.bigdata.storage.internal.Handles;
import com.libdbm.bigdata.storage.internal.Handles.Handle;
import com.libdbm.bigdata.storage.internal.Paths;
import com.libdbm.bigdata.storage.internal.Prepares;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * The local filesystem as a {@link Storage}, serving the {@code file} scheme.
 *
 * <ul>
 *   <li>{@link #create} writes a temp sibling ({@code <name>.libbigdata-<token>.tmp}) and, on
 *       {@link Output#commit}, forces it to disk and atomically moves it into place, then forces the parent
 *       directory, so the new object survives power loss.</li>
 *   <li>{@link #publish} writes and forces a temp sibling and hard-links it into place: exactly one concurrent
 *       publisher wins, and a crashed one leaves only an unlisted temp, which {@link #recover} removes.</li>
 *   <li>{@link #confine} canonicalizes both locations, so a symlink is resolved before the containment check, and
 *       fails closed on a link it cannot resolve.</li>
 *   <li>{@link #list} never lists its own temp files. A listing, flat or recursive, follows a symlink whose target
 *       lies within the listed prefix, ends with {@link Kind#DENIED} at one that leads outside it, and skips broken
 *       links; a recursive one also skips link cycles.</li>
 * </ul>
 *
 * <p>With {@code durable} (the default) a publish or a commit returns once its content and its name survive power
 * loss, on a filesystem that honours fsync: the content is forced, then the directory that names it, and each
 * directory a write makes has its parent forced. A directory that cannot be forced is {@link Kind#INDETERMINATE}: the
 * object is in place, its durability unknown. Where the platform refuses to force a directory at all (Windows, or a
 * filesystem that does not support it) the step is skipped and logged once a directory. Without {@code durable}
 * nothing is forced; atomicity and exclusivity are the same.
 *
 * <p>An open {@link Input} holds a file channel. Under a handle cap ({@link #HANDLES} unless
 * {@link #LocalStorage(boolean, int)} names another) at most that many channels stay open, besides those a read holds: past it, the least recently used idle channel is closed, and
 * its input opens the file again at its next read. A file opened again must be the one first opened: one renamed
 * over since is {@link Kind#CONFLICT}, and a deleted one {@link Kind#MISSING}. With no cap (0) an input keeps its
 * channel until it is closed, so it reads a file that was deleted or renamed over since. Either way, a channel closed
 * by an interrupted read is opened again at the next read.
 *
 * <p>One instance can be shared by every thread.
 */
public final class LocalStorage implements Storage {

    /**
     * The handle cap of a storage that names none: the most file channels it keeps open besides those a read holds.
     */
    public static final int HANDLES = 256;

    private static final int CHUNK = 64 * 1024;

    /**
     * Temp files written by {@link #create} and {@link #publish}, in a form reserved for them; never listed.
     */
    private static final Pattern TEMP = Pattern.compile("\\.libbigdata-[0-9a-f]{12}\\.tmp$");

    /**
     * The longest file name, in UTF-8 bytes, most file systems take (NAME_MAX).
     */
    private static final int LONGEST = 255;

    /**
     * The length of a temp file's suffix, {@code .libbigdata-<12 hex>.tmp}.
     */
    private static final int SUFFIX = 28;

    /**
     * The name of a temp file for the target named {@code name}: {@code <stem>.libbigdata-<token>.tmp}.
     *
     * @param name  the target's file name
     * @param token 12 hex digits
     * @return the temp file's name
     */
    static String temp(final String name, final String token) {
        return stem(name) + ".libbigdata-" + token + ".tmp";
    }

    /**
     * The stem of {@code name}'s temp files: the name itself, or, where the name and the suffix would pass
     * {@link #LONGEST} bytes, the name cut to fit and marked with a hash of it whole, so two long names sharing a
     * start keep apart.
     */
    private static String stem(final String name) {
        if (bytes(name) + SUFFIX <= LONGEST) {
            return name;
        }
        final var mark = "~" + HexFormat.of().toHexDigits(name.hashCode());
        var end = name.length();
        while (end > 0 && bytes(name.substring(0, end)) + mark.length() + SUFFIX > LONGEST) {
            end = name.offsetByCodePoints(end, -1);
        }
        return name.substring(0, end) + mark;
    }

    private static int bytes(final String text) {
        return text.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * The temp files an earlier version wrote ({@code x.0123456789ab.tmp}), which {@link #recover} removes for its
     * target alone, as a user file may have the form; they are listed.
     */
    private static final Pattern OLDER = Pattern.compile("\\.[0-9a-f]{12}\\.tmp$");

    private static final Paths HOST = Paths.HOST;

    private static final Logger LOGGER = LoggerFactory.getLogger(LocalStorage.class);

    private static final boolean WINDOWS = System.getProperty("os.name", "").startsWith("Windows");

    /**
     * The strerror texts of the link(2) failures that mean the filesystem cannot hold a hard link.
     */
    private static final Set<String> UNLINKABLE = Set.of("Operation not permitted", "Cross-device link",
            "Operation not supported", "Operation not supported on socket", "Function not implemented",
            "Too many links");

    /**
     * Whether a directory's refused force has been logged: once a process, as a platform that refuses one refuses
     * them all.
     */
    private static final AtomicBoolean UNSYNCED = new AtomicBoolean();

    /**
     * Called at each named step, with the location involved, so a test can fail or stop a writer there.
     */
    private final BiConsumer<String, Location> pause;

    /**
     * Whether a publish or commit forces its content and directories before it returns.
     */
    private final boolean durable;

    /**
     * Forces a directory: {@link #fsync}, or a test's stand-in.
     */
    private final Consumer<Path> sync;

    /**
     * The channels of the open inputs.
     */
    private final Handles handles;

    /**
     * The local filesystem, durable.
     */
    public LocalStorage() {
        this(true);
    }

    /**
     * The local filesystem, durable or not. Without {@code durable} nothing is
     * forced to disk, for scratch files that never outlive the process.
     *
     * @param durable whether a publish or commit returns only once its content and name survive power loss
     */
    public LocalStorage(final boolean durable) {
        this(durable, HANDLES);
    }

    /**
     * The local filesystem, durable or not, holding at most {@code handles} file channels open besides those a read
     * holds.
     *
     * @param durable whether a publish or commit returns only once its content and name survive power loss
     * @param handles the most channels kept open, at least 1, or 0 for no cap
     * @throws IllegalArgumentException for a negative cap
     */
    public LocalStorage(final boolean durable, final int handles) {
        this(null, durable, LocalStorage::fsync, handles);
    }

    /**
     * For tests: {@code pause} is called at each named step ({@code written}, {@code linked} and {@code synced} in a
     * publish, {@code flush} and {@code synced} in a commit, {@code delete}), and may throw an
     * {@link UncheckedIOException} to fail that step.
     */
    LocalStorage(final BiConsumer<String, Location> pause) {
        this(pause, true, LocalStorage::fsync, HANDLES);
    }

    /**
     * For tests: as {@link #LocalStorage(BiConsumer)}, durable or not, with {@code sync} in place of a directory
     * force; it may throw an {@link UncheckedIOException} to fail it.
     */
    LocalStorage(final BiConsumer<String, Location> pause, final boolean durable, final Consumer<Path> sync) {
        this(pause, durable, sync, HANDLES);
    }

    /**
     * For tests: as {@link #LocalStorage()}, its files opened for reading by {@code opener}.
     */
    LocalStorage(final Handles.Opener opener) {
        this(null, true, LocalStorage::fsync, new Handles(HANDLES, opener));
    }

    private LocalStorage(final BiConsumer<String, Location> pause, final boolean durable, final Consumer<Path> sync,
            final int handles) {
        this(pause, durable, sync, new Handles(handles));
    }

    private LocalStorage(final BiConsumer<String, Location> pause, final boolean durable, final Consumer<Path> sync,
            final Handles handles) {
        this.pause = pause;
        this.durable = durable;
        this.sync = sync;
        this.handles = handles;
    }

    /**
     * For tests: the channels of the open inputs.
     */
    Handles handles() {
        return handles;
    }

    private static Path path(final Location location) {
        return Path.of(location.path());
    }

    /**
     * The Err for a {@code location} this storage does not serve or whose path the file system refuses, or null.
     */
    private <T> Result<T, ErrorDetails> check(final Location location) {
        final Result<T, ErrorDetails> other = Checks.scheme(this, location);
        if (other != null) {
            return other;
        }
        try {
            path(location);
            return null;
        } catch (final InvalidPathException error) {
            return location.path().indexOf('\0') >= 0
                    ? Result.fail(Kind.INVALID, "A path cannot hold a NUL character")
                    : Result.fail(Kind.INVALID, "Invalid local path \"" + location.path() + "\": " + error.getReason(),
                            error);
        }
    }

    private static boolean internal(final Path path) {
        return TEMP.matcher(path.toString()).find();
    }

    /**
     * The details a filesystem {@code error} on {@code location} reports.
     */
    static ErrorDetails map(final IOException error, final Object location) {
        final var reason = error instanceof FileSystemException system && system.getReason() != null
                ? system.getReason() : error.getMessage();
        final Kind kind = switch (error) {
            case NoSuchFileException ignored -> Kind.MISSING;
            case FileAlreadyExistsException ignored -> Kind.CONFLICT;
            case AccessDeniedException ignored -> Kind.DENIED;
            // EPERM, which the JDK reports as a plain FileSystemException.
            default -> "Operation not permitted".equals(reason) ? Kind.DENIED : Kind.IO;
        };
        final var label = switch (kind) {
            case MISSING -> "Not found";
            case CONFLICT -> "Already exists";
            case DENIED -> "Access denied";
            default -> "I/O failure";
        };
        return new ErrorDetails(kind, label + ": " + location + (reason == null ? "" : " (" + reason + ")"), error);
    }

    private static boolean landed(final Path target, final Path temp) {
        try {
            return Files.isSameFile(target, temp);
        } catch (final IOException unknown) {
            return false;
        }
    }

    /**
     * {@code path} with the symlinks of its longest existing prefix resolved and the not-yet-created rest appended,
     * so a symlinked ancestor is followed even when the leaf (a write target) does not exist yet. Fails closed:
     * when the existing prefix cannot be resolved (a broken or unreadable link), this throws rather than fall back
     * to the lexical path, which is exactly how a sandbox check is bypassed.
     */
    static Path canonical(final Path path) throws IOException {
        var probe = path.toAbsolutePath().normalize();
        final var tail = new ArrayList<Path>();
        while (true) {
            if (Files.exists(probe, LinkOption.NOFOLLOW_LINKS)) {
                var real = probe.toRealPath();
                for (var i = tail.size() - 1; i >= 0; i--) {
                    real = real.resolve(tail.get(i));
                }
                return real;
            }
            final var parent = probe.getParent();
            if (parent == null) {
                return path.toAbsolutePath().normalize();
            }
            tail.add(probe.getFileName());
            probe = parent;
        }
    }

    /**
     * Forces {@code directory}, so a name just added to it survives power loss: the platform's directory fsync.
     *
     * @throws UncheckedIOException          when the directory cannot be forced
     * @throws UnsupportedOperationException where the platform cannot force a directory
     */
    static void fsync(final Path directory) {
        try (var channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static void unsynced(final Path directory, final Throwable reason) {
        if (UNSYNCED.compareAndSet(false, true)) {
            LOGGER.warn("Cannot fsync the directory {} ({}); no further directory is logged", directory,
                    reason.toString());
        }
    }

    /**
     * Atomically replaces {@code target} with {@code temp}, falling back to a plain replace where atomic is not.
     */
    static void replace(final Path temp, final Path target) throws IOException {
        try {
            Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (final AtomicMoveNotSupportedException unsupported) {
            Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    static void remove(final Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (final IOException ignored) {
            // Best effort: the original outcome is the one to report.
        }
    }

    private void step(final String name, final Location location) {
        if (pause != null) {
            pause.accept(name, location);
        }
    }

    @Override
    public String scheme() {
        return "file";
    }

    @Override
    public Result<Input, ErrorDetails> open(final Location location) {
        final Result<Input, ErrorDetails> invalid = check(location);
        if (invalid != null) {
            return invalid;
        }
        try {
            // A directory opens as a channel on POSIX and fails at the first read: refuse it here, with delete's
            // message; a link to a file still opens.
            if (Files.isDirectory(path(location))) {
                return Result.fail(Kind.IO, "I/O failure: " + location + " (Is a directory)");
            }
            return Result.ok(new LocalInput(location, handles, handles.open(path(location))));
        } catch (final IOException error) {
            return Result.err(map(error, location));
        }
    }

    @Override
    public Result<Output, ErrorDetails> create(final Location location) {
        final Result<Output, ErrorDetails> invalid = check(location);
        if (invalid != null) {
            return invalid;
        }
        final var target = path(location);
        final var temp = target.resolveSibling(temp(target.getFileName().toString(), Ids.token()));
        try {
            final var made = directories(target);
            if (made != null) {
                return Result.err(made);
            }
            final var channel = FileChannel.open(temp, StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW);
            return Result.ok(new LocalOutput(location, target, temp, channel));
        } catch (final IOException error) {
            return Result.err(map(error, location));
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>Writes and forces a temp sibling, then hard-links it to the target, which creates the target atomically and
     * fails when anything exists there, so exactly one of any number of concurrent publishers wins, across threads
     * and processes, and against any writer that never replaces a file. Readers never see partial content. A
     * publisher that crashes leaves at most an unlisted temp file, which {@link #recover} removes; the location stays
     * publishable.
     *
     * @return Ok when published; an Err of kind CONFLICT when an object already exists, of kind IO when a directory
     * is in the way, or of kind UNSUPPORTED on a filesystem without hard links (FAT, exFAT, some network and
     * FUSE mounts)
     */
    @Override
    public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
        final Result<Void, ErrorDetails> invalid = check(location);
        if (invalid != null) {
            return invalid;
        }
        final var target = path(location);
        final var temp = target.resolveSibling(temp(target.getFileName().toString(), Ids.token()));
        try {
            final var made = directories(target);
            if (made != null) {
                return Result.err(made);
            }
            try (var channel = FileChannel.open(temp, StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW)) {
                final var buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                if (durable) {
                    channel.force(true);
                }
            }
            step("written", location);
            return link(location, target, temp);
        } catch (final UncheckedIOException error) {
            return Result.err(map(error.getCause(), location));
        } catch (final IOException error) {
            return Result.err(map(error, location));
        } finally {
            // Consumed by the link on success, and a leftover on any failure; recover removes one that stays.
            remove(temp);
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>A replacing commit renames the staged file over the target, atomically where the filesystem can, and forces
     * the directory when durable; the staged file was forced when it was staged. An exclusive commit is a
     * {@link #publish}.
     */
    @Override
    public Result<Pending, ErrorDetails> prepare(final Location location, final String id, final boolean exclusive) {
        return Prepares.prepare(this, location, id, exclusive, mover());
    }

    @Override
    public Result<Prepared, ErrorDetails> resume(final Map<String, Object> token) {
        return Prepares.resume(this, token, mover());
    }

    private Prepares.Mover mover() {
        return new Prepares.Mover() {
            @Override
            public Result<Void, ErrorDetails> replace(final Location staged, final Location target) {
                final Result<Void, ErrorDetails> invalid = check(target);
                if (invalid != null) {
                    return invalid;
                }
                try {
                    LocalStorage.replace(path(staged), path(target));
                } catch (final IOException error) {
                    return Result.err(map(error, target));
                }
                return synced(target, path(target));
            }

            @Override
            public Result<Void, ErrorDetails> create(final Location staged, final Location target,
                    final byte[] bytes) {
                return publish(target, bytes);
            }
        };
    }

    /**
     * Links {@code temp} to {@code target}: the step at which a publish takes effect.
     */
    private Result<Void, ErrorDetails> link(final Location location, final Path target, final Path temp) {
        try {
            Files.createLink(target, temp);
            step("linked", location);
        } catch (final FileAlreadyExistsException exists) {
            if (Files.isDirectory(target, LinkOption.NOFOLLOW_LINKS)) {
                return Result.fail(Kind.IO, "Cannot publish " + location + ": a directory is in the way", exists);
            }
            return Result.fail(Kind.CONFLICT, "Already exists: " + location, exists);
        } catch (final UnsupportedOperationException unsupported) {
            return Result.fail(Kind.UNSUPPORTED, "Cannot publish " + location
                    + ": the filesystem does not support hard links", unsupported);
        } catch (final IOException | UncheckedIOException failure) {
            // A link that landed whose reply was lost (on NFS, say) is our publish.
            if (landed(target, temp)) {
                return synced(location, target);
            }
            final var error = failure instanceof UncheckedIOException unchecked ? unchecked.getCause()
                    : (IOException) failure;
            final var reason = error instanceof FileSystemException system ? system.getReason() : null;
            // link(2) fails with EPERM, EXDEV, ENOTSUP, EOPNOTSUPP, ENOSYS or EMLINK where the filesystem cannot
            // hold the hard link.
            if (reason != null && UNLINKABLE.contains(reason)) {
                return Result.fail(Kind.UNSUPPORTED, "Cannot publish " + location
                        + ": the filesystem does not support hard links (" + reason + ")", error);
            }
            return Result.err(map(error, location));
        }
        return synced(location, target);
    }

    /**
     * The publish of {@code target}, its directory forced when durable, then the {@code synced} step.
     */
    private Result<Void, ErrorDetails> synced(final Location location, final Path target) {
        if (!durable) {
            return Result.ok(null);
        }
        final var failure = sync(location, target);
        if (failure != null) {
            return Result.err(failure);
        }
        step("synced", location);
        return Result.ok(null);
    }

    /**
     * Recovers {@code location} after a crash, never removing {@code location} itself: {@link #recover(Location,
     * boolean)} with {@code last} false.
     *
     * @param location the object to recover
     * @return Ok, or the failure to list or remove what was left
     */
    public Result<Void, ErrorDetails> recover(final Location location) {
        return recover(location, false);
    }

    /**
     * Recovers {@code location} after a crash: removes the temp files a crashed {@link #create} or {@link #publish}
     * of it left (this version's form, or an earlier version's of this name alone), and the claim marker
     * ({@code .<name>.claim}) an earlier writer leaves beside it, and heals an interrupted backup-swap that a crashed
     * writer may leave on Windows (see {@link #heal}). An empty
     * {@code location} is deleted only when {@code last} says nothing follows it (the newest Delta commit): an
     * earlier version's crashed publish left one, and other engines read it as an empty object, so deleting one that
     * later objects follow could leave a gap. Never deletes a non-empty {@code location}. Nothing to recover is Ok.
     * Call it only when no writer can be publishing {@code location}.
     *
     * @param location the object to recover
     * @param last     whether nothing follows {@code location}, so an empty one may go
     * @return Ok, or the failure to list or remove what was left
     */
    public Result<Void, ErrorDetails> recover(final Location location, final boolean last) {
        final Result<Void, ErrorDetails> invalid = check(location);
        if (invalid != null) {
            return invalid;
        }
        final var target = path(location).toAbsolutePath();
        final var parent = target.getParent();
        if (parent == null || !Files.isDirectory(parent)) {
            return Result.ok(null);
        }
        final var prefix = target.getFileName() + ".";
        final var stem = stem(target.getFileName().toString()) + ".libbigdata-";
        try (var siblings = Files.newDirectoryStream(parent)) {
            if (last && Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS) && Files.size(target) == 0) {
                Files.delete(target);
            }
            for (final var sibling : siblings) {
                final var name = sibling.getFileName().toString();
                final var temp = TEMP.matcher(name).find() && name.startsWith(stem)
                        && name.length() == stem.length() + 16;
                final var older = OLDER.matcher(name).find() && name.startsWith(prefix)
                        && name.length() == prefix.length() + 16;
                final var marker = name.equals("." + target.getFileName() + ".claim");
                if ((marker || temp || older) && Files.isRegularFile(sibling, LinkOption.NOFOLLOW_LINKS)) {
                    Files.delete(sibling);
                }
            }
        } catch (final IOException | DirectoryIteratorException error) {
            return Result.err(map(error instanceof DirectoryIteratorException iterator ? iterator.getCause()
                    : (IOException) error, location));
        }
        return heal(location);
    }

    /**
     * Heals only an interrupted backup-swap of {@code location}, which other writers do on Windows: renames
     * the old target aside to {@code <target>.bak-<token>}, installs the new file, then deletes the backup. Restores
     * the backup when {@code location} is missing, or drops an orphaned backup beside an intact one. Unlike
     * {@link #recover} it removes nothing else, so an empty file stays to be reported as corrupt. Java's own
     * replace is a single atomic move and leaves no backup.
     */
    Result<Void, ErrorDetails> heal(final Location location) {
        final var target = path(location).toAbsolutePath();
        final var parent = target.getParent();
        if (parent == null || !Files.isDirectory(parent)) {
            return Result.ok(null);
        }
        final var prefix = target.getFileName() + ".bak-";
        final var backups = new ArrayList<Path>();
        try (var siblings = Files.newDirectoryStream(parent)) {
            for (final var sibling : siblings) {
                if (sibling.getFileName().toString().startsWith(prefix)
                        && Files.isRegularFile(sibling, LinkOption.NOFOLLOW_LINKS)) {
                    backups.add(sibling);
                }
            }
            if (backups.isEmpty()) {
                return Result.ok(null);
            }
            if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                // The target is intact: the backups are orphans of a completed swap.
                backups.forEach(LocalStorage::remove);
                return Result.ok(null);
            }
            // The target is missing: an interrupted swap left one backup. Reinstate it; drop any extras.
            Files.move(backups.getFirst(), target, StandardCopyOption.ATOMIC_MOVE);
            final var failure = durable ? sync(location, target) : null;
            backups.subList(1, backups.size()).forEach(LocalStorage::remove);
            return failure == null ? Result.ok(null) : Result.err(failure);
        } catch (final IOException | DirectoryIteratorException error) {
            return Result.err(map(error instanceof DirectoryIteratorException iterator ? iterator.getCause()
                    : (IOException) error, location));
        }
    }

    @Override
    public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
        final Result<Entry, ErrorDetails> invalid = check(prefix);
        if (invalid != null) {
            return Stream.of(invalid);
        }
        final var directory = path(prefix);
        if (!Files.isDirectory(directory)) {
            return Stream.empty();
        }
        final Walk walk;
        try {
            walk = new Walk(prefix, directory, canonical(directory), recursive);
        } catch (final IOException error) {
            return Stream.of(Result.err(map(error, prefix)));
        }
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(walk, Spliterator.ORDERED), false)
                .onClose(walk::close);
    }

    @Override
    public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
        final Result<Optional<Entry>, ErrorDetails> invalid = check(location);
        if (invalid != null) {
            return invalid;
        }
        try {
            final var attributes = Files.readAttributes(path(location), BasicFileAttributes.class);
            final var modified = attributes.lastModifiedTime().toInstant();
            return Result.ok(Optional.of(attributes.isDirectory() ? Entry.directory(location, modified)
                    : Entry.object(location, attributes.size(), modified)));
        } catch (final NoSuchFileException absent) {
            return Result.ok(Optional.empty());
        } catch (final IOException error) {
            return Result.err(map(error, location));
        }
    }

    @Override
    public Result<Void, ErrorDetails> delete(final Location location) {
        final Result<Void, ErrorDetails> invalid = check(location);
        if (invalid != null) {
            return invalid;
        }
        try {
            step("delete", location);
            final var path = path(location);
            if (Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
                return Result.fail(Kind.IO, "I/O failure: " + location + " (Is a directory)");
            }
            Files.deleteIfExists(path);
            return Result.ok(null);
        } catch (final UncheckedIOException error) {
            return Result.err(map(error.getCause(), location));
        } catch (final IOException error) {
            return Result.err(map(error, location));
        }
    }

    @Override
    public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
        final Result<Location, ErrorDetails> invalid = check(location);
        if (invalid != null) {
            return invalid;
        }
        final String base;
        final String checked;
        try {
            base = canonical(path(root)).toString();
            checked = canonical(path(location)).toString();
        } catch (final IOException error) {
            return Result.fail(Kind.DENIED, "Access denied: \"" + location + "\" cannot be resolved", error);
        }
        // Both sides are canonical, so a symlink pointing outside the root is caught even when the lexical path
        // looks contained.
        if (!checked.equals(base) && !HOST.isWithin(base, checked)) {
            return Result.fail(Kind.DENIED, "Access denied: \"" + location + "\" resolves outside \"" + root
                    + "\" (pass allowExternalPaths to permit external locations)");
        }
        return Result.ok(Location.file(checked));
    }

    /**
     * Forces the directory holding {@code path}. Null when it is forced, or where the platform
     * refuses (Windows, or a filesystem that cannot), which is logged once a directory; elsewhere a failure is
     * {@link Kind#INDETERMINATE}, as the name exists and its durability is unknown.
     */
    private ErrorDetails sync(final Location location, final Path path) {
        final var directory = path.toAbsolutePath().getParent();
        if (directory == null) {
            return null;
        }
        try {
            sync.accept(directory);
            return null;
        } catch (final UnsupportedOperationException refused) {
            unsynced(directory, refused);
            return null;
        } catch (final UncheckedIOException failure) {
            if (WINDOWS) {
                unsynced(directory, failure.getCause());
                return null;
            }
            final var error = failure.getCause();
            final var reason = error instanceof FileSystemException system && system.getReason() != null
                    ? system.getReason() : error.getMessage();
            return new ErrorDetails(Kind.INDETERMINATE, location + " is in place, but its directory could not be synced"
                    + (reason == null ? "" : " (" + reason + ")"), error);
        }
    }

    /**
     * Creates the missing directories above {@code target}; when durable, forces the parent of each one created, in
     * order from the outermost, so the directories a write makes survive power loss with the name it adds.
     *
     * @return null, or INDETERMINATE when a parent cannot be forced
     * @throws IOException when a directory cannot be created
     */
    private ErrorDetails directories(final Path target) throws IOException {
        final var parent = target.toAbsolutePath().getParent();
        if (parent == null) {
            return null;
        }
        final var missing = new ArrayDeque<Path>();
        for (var probe = parent; probe != null && !Files.isDirectory(probe); probe = probe.getParent()) {
            missing.push(probe);
        }
        if (missing.isEmpty()) {
            return null;
        }
        Files.createDirectories(parent);
        if (!durable) {
            return null;
        }
        for (final var created : missing) {
            final var failure = sync(Location.file(created.toString()), created);
            if (failure != null) {
                return failure;
            }
        }
        return null;
    }

    /**
     * The entries of a listing, read lazily. A flat listing reads one directory; a recursive one keeps a stack of
     * open directories and lists each real directory once, so a tree of links is listed in time linear in its
     * directories and a cycle ends. A directory a link inside {@code base} leads to is listed under the first such
     * link in sorted order (its winner, found by a first pass that follows no link) and passed over at its own path,
     * where it is listed at the end should that link not be reached. Either ends with {@link Kind#DENIED} at a link
     * leading outside {@code base}, the listed prefix's canonical path.
     */
    private static final class Walk implements Iterator<Result<Entry, ErrorDetails>>, AutoCloseable {

        private final Location prefix;
        private final Path base;
        private final boolean recursive;
        private final ArrayDeque<Frame> frames = new ArrayDeque<>();
        /**
         * The real paths of the directories listed so far.
         */
        private final Set<Path> visited = new HashSet<>();
        /**
         * For each directory a link inside {@code base} leads to, the canonical path of the first such link.
         */
        private final Map<Path, Path> winners;
        /**
         * The directories passed over at their own path for a winning link, listed at the end if it is not reached.
         */
        private final ArrayDeque<Frame.Deferred> pending = new ArrayDeque<>();
        private Result<Entry, ErrorDetails> next;
        private boolean done;

        /**
         * A walk of {@code directory}, whose canonical path is {@code base}; into subdirectories when recursive.
         */
        Walk(final Location prefix, final Path directory, final Path base, final boolean recursive)
                throws IOException {
            this.prefix = prefix;
            this.base = base;
            this.recursive = recursive;
            this.winners = recursive ? winners(base) : Map.of();
            visited.add(base);
            push(directory, base);
        }

        /**
         * For each directory within {@code base} that a link within it leads to, the canonical path of the first
         * such link in sorted order. A link to {@code base} or one of its own ancestors (a cycle), leading outside
         * {@code base}, or broken, is not counted; nor is one below a directory that cannot be read.
         */
        private static Map<Path, Path> winners(final Path base) throws IOException {
            final var winners = new HashMap<Path, Path>();
            Files.walkFileTree(base, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(final Path file, final BasicFileAttributes attributes) {
                    if (attributes.isSymbolicLink()) {
                        try {
                            final var target = file.toRealPath();
                            if (!target.equals(base) && target.startsWith(base) && !file.startsWith(target)
                                    && Files.isDirectory(target)) {
                                winners.merge(target, file,
                                        (first, other) -> first.toString().compareTo(other.toString()) <= 0 ? first
                                                : other);
                            }
                        } catch (final IOException broken) {
                            // Not a link to a directory there is.
                        }
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(final Path file, final IOException error) {
                    // The listing itself reports it.
                    return FileVisitResult.CONTINUE;
                }
            });
            return winners;
        }

        private static void close(final Frame frame) {
            try {
                frame.stream.close();
            } catch (final IOException ignored) {
                // Nothing more is read from it.
            }
        }

        private void push(final Path directory, final Path real) throws IOException {
            final var stream = Files.newDirectoryStream(directory);
            frames.push(new Frame(stream, stream.iterator(), real));
        }

        private void pop() {
            close(frames.pop());
        }

        @Override
        public void close() {
            while (!frames.isEmpty()) {
                pop();
            }
            done = true;
        }

        private void fail(final ErrorDetails error) {
            next = Result.err(error);
            close();
        }

        @Override
        public boolean hasNext() {
            while (next == null && !done) {
                if (frames.isEmpty()) {
                    final var deferred = pending.poll();
                    if (deferred == null) {
                        done = true;
                        break;
                    }
                    if (visited.add(deferred.real())) {
                        try {
                            push(deferred.path(), deferred.real());
                        } catch (final IOException error) {
                            fail(map(error, deferred.path()));
                        }
                    }
                    continue;
                }
                final var frame = frames.peek();
                final Path path;
                try {
                    if (!frame.paths.hasNext()) {
                        pop();
                        continue;
                    }
                    path = frame.paths.next();
                } catch (final DirectoryIteratorException error) {
                    fail(map(error.getCause(), prefix));
                    break;
                }
                if (internal(path)) {
                    continue;
                }
                try {
                    visit(frame, path);
                } catch (final IOException error) {
                    fail(map(error, path));
                }
            }
            return next != null;
        }

        private void visit(final Frame frame, final Path path) throws IOException {
            // A link is confined before its target is read, so nothing outside the prefix is stat'd.
            final var link = Files.isSymbolicLink(path);
            final Path real;
            if (link) {
                try {
                    real = path.toRealPath();
                } catch (final NoSuchFileException broken) {
                    return;
                }
                if (!real.equals(base) && !real.startsWith(base)) {
                    fail(new ErrorDetails(Kind.DENIED, "Access denied: the link " + path + " leads outside "
                            + prefix, null));
                    return;
                }
            } else {
                real = null;
            }
            final BasicFileAttributes attributes;
            try {
                // Follows a link to its target.
                attributes = Files.readAttributes(path, BasicFileAttributes.class);
            } catch (final NoSuchFileException broken) {
                return;
            }
            final var location = Location.file(path.toString());
            final var modified = attributes.lastModifiedTime().toInstant();
            if (!recursive) {
                if (attributes.isDirectory()) {
                    next = Result.ok(Entry.directory(location, modified));
                } else if (attributes.isRegularFile()) {
                    next = Result.ok(Entry.object(location, attributes.size(), modified));
                }
                return;
            }
            if (attributes.isDirectory()) {
                final var canonical = frame.real().resolve(path.getFileName());
                if (!link && winners.containsKey(canonical)) {
                    pending.add(new Frame.Deferred(path, canonical));
                    return;
                }
                if (link && !canonical.equals(winners.get(real))) {
                    return;
                }
                if (visited.add(link ? real : canonical)) {
                    push(path, link ? real : canonical);
                }
            } else if (attributes.isRegularFile()) {
                next = Result.ok(Entry.object(location, attributes.size(), modified));
            }
        }

        @Override
        public Result<Entry, ErrorDetails> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final var entry = next;
            next = null;
            return entry;
        }

        /**
         * An open directory and its canonical path.
         */
        private record Frame(DirectoryStream<Path> stream, Iterator<Path> paths, Path real) {

            /**
             * A directory passed over at {@code path} for a link, with its canonical path.
             */
            private record Deferred(Path path, Path real) {
            }
        }
    }

    /**
     * A read handle over a file's channel, leased from the storage's pool for each read. {@link #read} uses
     * positional reads, which are safe from several threads; {@link #stream} reads sequentially under a lock, seeking
     * only when it must (and after its channel was opened again), so it also drains a file that cannot seek (a named
     * pipe, whose channel the pool never closes).
     */
    private static final class LocalInput implements Input {

        private final Location location;
        private final Handles handles;
        private final Handle handle;
        private final long length;
        private long cursor;

        // The channel the cursor is a position of: another, opened again, starts at 0.
        private FileChannel positioned;

        LocalInput(final Location location, final Handles handles, final Handle handle) {
            this.location = location;
            this.handles = handles;
            this.handle = handle;
            this.length = handle.length();
        }

        private ErrorDetails failure(final IOException error) {
            return error instanceof Handles.Changed changed
                    ? new ErrorDetails(Kind.CONFLICT, changed.getMessage() + ": " + location, error)
                    : map(error, location);
        }

        @Override
        public long length() {
            return length;
        }

        @Override
        public Result<byte[], ErrorDetails> read(final long offset, final int count) {
            final Result<byte[], ErrorDetails> outside = Checks.range(offset, count, length);
            if (outside != null) {
                return outside;
            }
            final var buffer = ByteBuffer.allocate((int) Math.min(count, length - offset));
            try {
                final var channel = handles.lease(handle);
                try {
                    while (buffer.hasRemaining()) {
                        if (channel.read(buffer, offset + buffer.position()) < 0) {
                            break;
                        }
                    }
                } finally {
                    handles.release(handle);
                }
            } catch (final IOException error) {
                return Result.err(failure(error));
            }
            return Result.ok(buffer.position() == buffer.capacity() ? buffer.array()
                    : Arrays.copyOf(buffer.array(), buffer.position()));
        }

        /**
         * Up to a chunk from {@code position}, read through the channel's own position; empty at the end.
         */
        private synchronized Result<byte[], ErrorDetails> chunk(final long position) {
            try {
                final var channel = handles.lease(handle);
                try {
                    final var moved = cursor != position || (positioned != null && channel != positioned);
                    // Unknown until the read succeeds: a failed move or read may leave the channel anywhere.
                    cursor = -1;
                    if (moved) {
                        channel.position(position);
                    }
                    positioned = channel;
                    final var buffer = ByteBuffer.allocate(CHUNK);
                    final var read = channel.read(buffer);
                    cursor = position + Math.max(0, read);
                    return Result.ok(read <= 0 ? new byte[0] : Arrays.copyOf(buffer.array(), read));
                } finally {
                    handles.release(handle);
                }
            } catch (final IOException error) {
                return Result.err(failure(error));
            }
        }

        /**
         * Reads to the end of the file rather than to {@link #length}, so it also drains a named pipe.
         */
        @Override
        public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
            final var iterator = new Iterator<Result<byte[], ErrorDetails>>() {
                private long position = offset;
                private Result<byte[], ErrorDetails> pending;
                private boolean done;

                @Override
                public boolean hasNext() {
                    if (pending == null && !done) {
                        if (position < 0) {
                            pending = Result.fail(Kind.INVALID, "Stream from " + position + " of " + location);
                            done = true;
                        } else {
                            final var chunk = chunk(position);
                            if (!chunk.ok()) {
                                pending = chunk;
                                done = true;
                            } else if (chunk.value().length == 0) {
                                done = true;
                            } else {
                                pending = chunk;
                                position += chunk.value().length;
                            }
                        }
                    }
                    return pending != null;
                }

                @Override
                public Result<byte[], ErrorDetails> next() {
                    if (!hasNext()) {
                        throw new NoSuchElementException();
                    }
                    final var chunk = pending;
                    pending = null;
                    return chunk;
                }
            };
            return StreamSupport.stream(Spliterators.spliteratorUnknownSize(iterator, Spliterator.ORDERED), false);
        }

        @Override
        public void close() {
            handles.close(handle);
        }
    }

    /**
     * A write to a temp sibling, moved into place on commit.
     */
    private final class LocalOutput implements Output {

        private final Location location;
        private final Path target;
        private final Path temp;
        private final FileChannel channel;
        private long position;
        private ErrorDetails failure;
        private boolean done;

        LocalOutput(final Location location, final Path target, final Path temp, final FileChannel channel) {
            this.location = location;
            this.target = target;
            this.temp = temp;
            this.channel = channel;
        }

        @Override
        public long position() {
            return position;
        }

        @Override
        public Result<Void, ErrorDetails> write(final byte[] bytes) {
            if (failure != null) {
                return Result.err(failure);
            }
            if (done) {
                return Result.fail(Kind.INVALID, "Write after commit: " + location);
            }
            try {
                final var buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                position += bytes.length;
                return Result.ok(null);
            } catch (final IOException error) {
                failure = map(error, location);
                release();
                return Result.err(failure);
            }
        }

        /**
         * Closes the channel and removes the temp file.
         */
        private void release() {
            try {
                channel.close();
            } catch (final IOException ignored) {
                // Already closed by a failed write.
            }
            remove(temp);
        }

        @Override
        public Result<Void, ErrorDetails> commit() {
            if (failure != null) {
                return Result.err(failure);
            }
            if (done) {
                return Result.ok(null);
            }
            done = true;
            try {
                step("flush", location);
                // The content is durable before the rename publishes it.
                if (durable) {
                    channel.force(true);
                }
                channel.close();
                replace(temp, target);
                if (!durable) {
                    return Result.ok(null);
                }
                final var unsynced = sync(location, target);
                if (unsynced != null) {
                    // Kept, so a second commit reports it too rather than Ok.
                    failure = unsynced;
                    return Result.err(unsynced);
                }
                step("synced", location);
                return Result.ok(null);
            } catch (final UncheckedIOException error) {
                failure = map(error.getCause(), location);
            } catch (final IOException error) {
                failure = map(error, location);
            }
            // Release the handle, and the temp's space, before reporting the failure.
            release();
            return Result.err(failure);
        }

        @Override
        public void abort() {
            if (done) {
                return;
            }
            done = true;
            // A commit after an abort publishes nothing, so it fails.
            if (failure == null) {
                failure = new ErrorDetails(Kind.INVALID, "Close after abort: " + location);
            }
            release();
        }

        @Override
        public void close() {
            // A write never committed is abandoned, so a throw inside try-with-resources publishes nothing; after a
            // commit or an abort there is nothing to do (abort does nothing then).
            abort();
        }
    }
}
