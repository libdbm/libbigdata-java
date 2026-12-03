package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Domain;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.DeltaLog.Snapshot;
import com.libdbm.bigdata.format.delta.DeltaLog.Transaction;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * The capped line walk of a log file and the fold of its actions into a snapshot. A file is streamed from
 * {@code Input.stream()}, never loaded whole (but a commit of at most {@link #SMALL} bytes, read in one read), with its
 * caps checked on the raw bytes before any decoding: {@link Limits#LOG} for the file and {@link #LINE} for one line,
 * each LIMIT. Lines end at {@code \n}, a trailing {@code \r} dropped. Every failure throws a {@link Malformed}.
 */
public final class Replay {

    /**
     * The cap on one line's raw bytes, so a file with no newline cannot buffer whole: 256 MiB.
     */
    public static final long LINE = 256L << 20;

    /**
     * How many commits {@link #commits} reads at once.
     */
    public static final int AHEAD = 8;

    /**
     * The largest commit {@link #commits} reads in one read: 1 MiB.
     */
    public static final int SMALL = 1 << 20;

    private Replay() {
    }

    /**
     * The name of the commit file of {@code version}.
     *
     * @param version the version
     * @return {@code NNNNNNNNNNNNNNNNNNNN.json}, the version zero-padded to 20 digits
     */
    public static String name(final long version) {
        return String.format("%020d.json", version);
    }

    /**
     * The failure for an empty checkpoint at {@code path}. A checkpoint holds the table's
     * protocol and metadata, so an empty one is never valid. An empty commit is read as a version with no actions
     * ({@link #commit}), as Spark, delta-rs and DuckDB read the one a crashed publish leaves.
     *
     * @param path the empty file
     * @return the CORRUPT failure, to throw
     */
    public static Malformed empty(final Location path) {
        return Malformed.corrupt("Delta checkpoint " + path + " is empty");
    }

    /**
     * Streams the file at {@code path} line by line into {@code apply}, under {@link Limits#LOG} and {@link #LINE}.
     *
     * @param storage where the file is
     * @param path    the file
     * @param apply   what to do with each line, blank ones included
     */
    public static void lines(final Storage storage, final Location path, final Consumer<String> apply) {
        lines(storage, path, false, Limits.LOG, LINE, line -> {
            apply.accept(line);
            return true;
        });
    }

    /**
     * Streams the commit file at {@code path} line by line into {@code apply}, as {@link #lines} does, except that a
     * zero-byte commit is a version with no actions. A line {@code apply} finds CORRUPT is CORRUPT naming the file:
     * {@code Delta log file <path> has a malformed action: }
     * and the failure's message.
     *
     * @param storage where the file is
     * @param path    the commit file
     * @param apply   what to do with each line, blank ones included
     */
    public static void commit(final Storage storage, final Location path, final Consumer<String> apply) {
        lines(storage, path, true, Limits.LOG, LINE, parsed(path, apply));
    }

    /**
     * {@code apply} over each line of a commit, a CORRUPT failure of it naming the file.
     */
    private static Predicate<String> parsed(final Location path, final Consumer<String> apply) {
        return line -> {
            try {
                apply.accept(line);
            } catch (final Malformed malformed) {
                if (malformed.details().kind() != Kind.CORRUPT) {
                    throw malformed;
                }
                throw Malformed.corrupt("Delta log file " + path + " has a malformed action: "
                        + malformed.details().message());
            }
            return true;
        };
    }

    /**
     * Applies {@code apply} to each line of the commit files {@code paths}, in order, as {@link #commit} reads each.
     * Up to {@link #AHEAD} commits are read at once, a commit of at most {@link #SMALL}
     * bytes in one read, so the reads of a long log overlap; a larger one is streamed when its turn comes. Each file
     * is confined to {@code root} through any symlink before it is opened. A failure is the first one in version
     * order. The reads count into the caller's {@link Counters}, when it has any.
     *
     * @param storage where the log is
     * @param root    the table's root, to confine the commits to
     * @param paths   the commit files, in version order
     * @param apply   what to do with each line, blank ones included
     */
    public static void commits(final Storage storage, final Location root, final List<Location> paths,
            final Consumer<String> apply) {
        if (paths.isEmpty()) {
            return;
        }
        final var counters = Counters.current();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            final var fetches = new ArrayList<Future<byte[]>>(paths.size());
            for (var i = 0; i < paths.size(); i++) {
                while (fetches.size() < paths.size() && fetches.size() < i + AHEAD) {
                    final var path = paths.get(fetches.size());
                    fetches.add(executor.submit(() -> counters == null ? fetch(storage, root, path)
                            : counters.measure(() -> fetch(storage, root, path))));
                }
                final var path = paths.get(i);
                final var bytes = join(fetches.get(i));
                // Its bytes are no longer held.
                fetches.set(i, null);
                if (bytes == null) {
                    commit(storage, path, apply);
                } else if (bytes.length > 0) {
                    walk(path, List.of(Result.<byte[], ErrorDetails>ok(bytes)).iterator(), Limits.LOG, LINE,
                            parsed(path, apply));
                }
            }
        }
    }

    /**
     * The bytes of the commit at {@code path} when it holds at most {@link #SMALL}, null for a larger one.
     */
    private static byte[] fetch(final Storage storage, final Location root, final Location path) {
        Malformed.unwrap(storage.confine(root, path));
        try (var input = Malformed.unwrap(storage.open(path))) {
            if (input.length() > SMALL) {
                return null;
            }
            return input.length() == 0 ? new byte[0] : Malformed.unwrap(input.read(0, (int) input.length()));
        }
    }

    /**
     * What {@code future} gives, its unchecked failure rethrown as itself.
     */
    private static byte[] join(final Future<byte[]> future) {
        try {
            return future.get();
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while reading the Delta log", error);
        } catch (final ExecutionException error) {
            if (error.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (error.getCause() instanceof Error fatal) {
                throw fatal;
            }
            throw new IllegalStateException(error.getCause());
        }
    }

    /**
     * Streams the file at {@code path} line by line into {@code apply} until it returns false, under the caps
     * given. A zero-byte file is a commit with no lines, or else CORRUPT ({@link #empty}); more than {@code most}
     * bytes, or more than {@code longest} bytes without a newline, LIMIT; a line that is not UTF-8 CORRUPT.
     *
     * @param storage where the file is
     * @param path    the file
     * @param commit  whether the file is a commit, which may be empty
     * @param most    the cap on the file's raw bytes
     * @param longest the cap on one line's raw bytes
     * @param apply   what to do with each line, blank ones included; false to stop reading
     */
    public static void lines(final Storage storage, final Location path, final boolean commit, final long most,
            final long longest, final Predicate<String> apply) {
        final var input = Malformed.unwrap(storage.open(path));
        try (input; var chunks = input.stream()) {
            if (input.length() == 0) {
                if (commit) {
                    return;
                }
                throw empty(path);
            }
            walk(path, chunks.iterator(), most, longest, apply);
        }
    }

    /**
     * The lines of the file at {@code path}, whose bytes {@code chunks} gives, into {@code apply}, as {@link #lines}
     * walks them.
     */
    private static void walk(final Location path, final Iterator<Result<byte[], ErrorDetails>> chunks,
            final long most, final long longest, final Predicate<String> apply) {
        var total = 0L;
        final var line = new ByteArrayOutputStream();
        while (chunks.hasNext()) {
            final var bytes = Malformed.unwrap(chunks.next());
            var start = 0;
            for (var index = 0; index < bytes.length; index++) {
                if (++total > most) {
                    throw new Malformed(new ErrorDetails(Kind.LIMIT, "Delta metadata file exceeds the " + most
                            + "-byte replay cap: " + path));
                }
                if (bytes[index] == '\n') {
                    line.write(bytes, start, index - start);
                    if (!apply.test(decode(line, path))) {
                        return;
                    }
                    line.reset();
                    start = index + 1;
                } else if (line.size() + index - start + 1 > longest) {
                    throw new Malformed(new ErrorDetails(Kind.LIMIT, "Delta metadata line exceeds the " + longest
                            + "-byte cap (no newline in " + path + ")"));
                }
            }
            line.write(bytes, start, bytes.length - start);
        }
        if (line.size() > 0) {
            apply.test(decode(line, path));
        }
    }

    /**
     * The line in {@code buffer}, a trailing {@code \r} dropped, decoded strictly as UTF-8.
     */
    private static String decode(final ByteArrayOutputStream buffer, final Location path) {
        final var bytes = buffer.toByteArray();
        final var length = bytes.length > 0 && bytes[bytes.length - 1] == '\r' ? bytes.length - 1 : bytes.length;
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes, 0, length)).toString();
        } catch (final CharacterCodingException error) {
            throw Malformed.corrupt("Malformed UTF-8 in Delta log file " + path);
        }
    }

    /**
     * The commit time of the commit file at {@code path}. Only the first line is
     * read; its {@code commitInfo.timestamp} when it has one, else (an empty commit included) the file's modified
     * time.
     *
     * @param storage where the file is
     * @param path    the commit file
     * @return the commit time
     */
    public static Instant time(final Storage storage, final Location path) {
        final var first = new ArrayList<String>(1);
        lines(storage, path, true, Limits.LOG, LINE, line -> {
            if (line.isEmpty()) {
                return true;
            }
            first.add(line);
            return false;
        });
        if (!first.isEmpty()) {
            if (!(Malformed.unwrap(JSON.parse(first.getFirst(), true)) instanceof Map<?, ?> action)) {
                throw Malformed.corrupt("Malformed Delta log line: not a JSON object");
            }
            final var info = action.get("commitInfo");
            if (info != null && !(info instanceof Map<?, ?>)) {
                throw Malformed.corrupt("Malformed Delta commitInfo action: not a JSON object");
            }
            if (info instanceof Map<?, ?> map && map.get("timestamp") instanceof Long stamp) {
                return Instant.ofEpochMilli(stamp);
            }
        }
        final var entry = Malformed.unwrap(storage.stat(path));
        return entry.orElseThrow(() -> new Malformed(new ErrorDetails(Kind.MISSING, "Delta commit " + path
                + " vanished while it was read"))).modified();
    }

    /**
     * The state of a fold: the protocol and metadata, which each action replaces, the live files keyed by path and
     * deletion vector, in the order they were first added, and what a checkpoint keeps beside them: the latest
     * {@code txn} of each application, the live {@code domainMetadata} actions and the {@code remove} tombstones.
     */
    public static final class Fold {

        private final Map<String, Add> files = new LinkedHashMap<>();
        private final Map<String, Transaction> transactions = new LinkedHashMap<>();
        private final Map<String, Map<String, Object>> domains = new LinkedHashMap<>();
        private final Map<String, Remove> tombstones = new LinkedHashMap<>();
        private Protocol protocol;
        private Metadata metadata;

        /**
         * An empty fold.
         */
        public Fold() {
        }

        /**
         * A fold holding this one's state, in its order, which the lines applied to it leave this one without: the
         * snapshot memo's fold carried on to a later version.
         *
         * @return the copy
         */
        public Fold copy() {
            final var copy = new Fold();
            copy.files.putAll(files);
            copy.transactions.putAll(transactions);
            copy.domains.putAll(domains);
            copy.tombstones.putAll(tombstones);
            copy.protocol = protocol;
            copy.metadata = metadata;
            return copy;
        }

        /**
         * Applies one line of a commit or JSON checkpoint. A blank line is skipped.
         *
         * @param line the line
         */
        public void line(final String line) {
            if (!line.isBlank()) {
                final var object = Actions.object(line);
                Actions.read(object).ifPresent(this::apply);
                other(object);
            }
        }

        /**
         * Applies one row of a Parquet checkpoint, in the form of a decoded line. Its {@code remove} rows are
         * tombstones for files no version from here on reads, and its rows are unordered against the adds: kept as
         * tombstones, never applied to the live set.
         *
         * @param object the row's action
         */
        public void row(final Map<?, ?> object) {
            if (!object.containsKey("remove")) {
                Actions.read(object).ifPresent(this::apply);
            }
            other(object);
        }

        /**
         * Keeps a {@code txn}, a {@code domainMetadata} or a {@code remove} tombstone.
         */
        private void other(final Map<?, ?> object) {
            if (object.get("txn") instanceof Map<?, ?> txn) {
                final var value = Actions.transaction(txn);
                transactions.put(value.app(), value);
            } else if (object.get("domainMetadata") instanceof Map<?, ?> domain) {
                final var value = Actions.domain(domain);
                final var name = (String) value.get("domain");
                if (Boolean.TRUE.equals(value.get("removed"))) {
                    domains.remove(name);
                } else {
                    domains.put(name, value);
                }
            } else if (object.get("remove") instanceof Map<?, ?> remove
                    && Actions.read(Map.of("remove", remove)).orElseThrow() instanceof Remove value) {
                tombstones.put(value.key(), value);
            }
        }

        /**
         * Applies one action. {@code protocol} and {@code metaData} replace, {@code add}
         * puts by key, {@code remove} drops by key, {@code txn} puts by application and {@code domainMetadata} puts
         * or drops by domain.
         *
         * @param action the action
         */
        public void apply(final Action action) {
            switch (action) {
                case Protocol value -> protocol = value;
                case Metadata value -> metadata = value;
                case Add add -> files.put(add.key(), add);
                case Remove remove -> files.remove(remove.key());
                case Transaction transaction -> transactions.put(transaction.app(), transaction);
                case Domain domain -> {
                    if (domain.removed()) {
                        domains.remove(domain.domain());
                    } else {
                        domains.put(domain.domain(), Actions.domain((Map<?, ?>) Actions.json(domain)
                                .get("domainMetadata")));
                    }
                }
            }
        }

        /**
         * The snapshot the fold holds at {@code version}; no {@code metaData} is CORRUPT. A file removed and added
         * back is live, not a tombstone.
         *
         * @param version the version folded to
         * @return the snapshot
         */
        public Snapshot snapshot(final long version) {
            if (metadata == null) {
                throw Malformed.corrupt("Delta log has no metaData up to version " + version);
            }
            final var removed = tombstones.values().stream().filter(remove -> !files.containsKey(remove.key()))
                    .toList();
            return new Snapshot(version, Optional.ofNullable(protocol), metadata, new ArrayList<>(files.values()),
                    transactions, domains, removed);
        }
    }
}
