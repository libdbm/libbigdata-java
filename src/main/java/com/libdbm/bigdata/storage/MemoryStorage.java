package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.internal.Checks;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * An in-memory {@link Storage} with object-store semantics, serving the {@code mem} scheme, for tests and for callers
 * that want a store with no filesystem.
 *
 * <p>Keys are flat: there is no rename, a {@link #create} is visible only once its {@link Output#commit} succeeds,
 * {@link #publish} is an atomic conditional put, and {@link #list} matches by prefix. Reads after writes are strongly
 * consistent. Each instance is an independent store; the location's authority names a bucket within it. It is safe
 * to use from several threads; one {@link Output} is for one thread.
 *
 * <p>A limit, when set, caps the total stored bytes: a write that would exceed it fails with {@link Kind#LIMIT} and
 * leaves the store unchanged. A {@link Fault} injects failures.
 */
public final class MemoryStorage implements Storage {

    private static final int CHUNK = 64 * 1024;
    private final Fault fault;
    private final long limit;
    private final TreeMap<String, Stored> objects = new TreeMap<>();
    private long used;

    /**
     * An empty store with no limit and no faults.
     */
    public MemoryStorage() {
        this(null, Long.MAX_VALUE);
    }

    /**
     * An empty store that holds at most {@code limit} bytes.
     *
     * @param limit the cap on the total stored bytes
     */
    public MemoryStorage(final long limit) {
        this(null, limit);
    }

    /**
     * An empty store whose operations {@code fault} may fail.
     *
     * @param fault decides which operations fail
     */
    public MemoryStorage(final Fault fault) {
        this(fault, Long.MAX_VALUE);
    }

    /**
     * An empty store with a fault and a limit. Throws {@link IllegalArgumentException} for a negative limit.
     *
     * @param fault decides which operations fail; null for none
     * @param limit the cap on the total stored bytes; {@code Long.MAX_VALUE} for none
     */
    public MemoryStorage(final Fault fault, final long limit) {
        if (limit < 0) {
            throw new IllegalArgumentException("A negative limit: " + limit);
        }
        this.fault = fault;
        this.limit = limit;
    }

    private static String key(final Location location) {
        return location.authority() + "/" + location.path();
    }

    @Override
    public String scheme() {
        return "mem";
    }

    /**
     * The total bytes stored.
     *
     * @return the sum of every object's size
     */
    public synchronized long used() {
        return used;
    }

    private Optional<Fault.Injection> fault(final Fault.Operation operation, final Location location) {
        return fault == null ? Optional.empty() : fault.apply(operation, location);
    }

    /**
     * The limit failure for replacing {@code key}'s object with {@code size} bytes, or null when it fits.
     */
    private ErrorDetails room(final String key, final long size) {
        if (limit == Long.MAX_VALUE) {
            return null;
        }
        final var existing = objects.get(key);
        final var total = used - (existing == null ? 0 : existing.bytes.length) + size;
        if (total <= limit) {
            return null;
        }
        return new ErrorDetails(Kind.LIMIT, "Memory storage limit of " + limit + " bytes exceeded (" + total
                + " bytes)", null);
    }

    private void put(final String key, final byte[] bytes) {
        final var existing = objects.get(key);
        used += bytes.length - (existing == null ? 0 : existing.bytes.length);
        objects.put(key, new Stored(bytes, Instant.now()));
    }

    @Override
    public Result<Input, ErrorDetails> open(final Location location) {
        final Result<Input, ErrorDetails> invalid = Checks.scheme(this, location);
        if (invalid != null) {
            return invalid;
        }
        final var injected = fault(Fault.Operation.OPEN, location);
        if (injected.isPresent()) {
            return Result.err(injected.get().error());
        }
        final Stored stored;
        synchronized (this) {
            stored = objects.get(key(location));
        }
        if (stored == null) {
            return Result.fail(Kind.MISSING, "No such object: " + location);
        }
        return Result.ok(new MemoryInput(location, stored.bytes));
    }

    @Override
    public Result<Output, ErrorDetails> create(final Location location) {
        final Result<Output, ErrorDetails> invalid = Checks.scheme(this, location);
        if (invalid != null) {
            return invalid;
        }
        final var injected = fault(Fault.Operation.CREATE, location);
        if (injected.isPresent()) {
            return Result.err(injected.get().error());
        }
        return Result.ok(new MemoryOutput(location));
    }

    @Override
    public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
        final Result<Void, ErrorDetails> invalid = Checks.scheme(this, location);
        if (invalid != null) {
            return invalid;
        }
        final var key = key(location);
        final var injected = fault(Fault.Operation.PUBLISH, location);
        if (injected.isPresent() && !injected.get().applied()) {
            return Result.err(injected.get().error());
        }
        synchronized (this) {
            if (objects.containsKey(key)) {
                return Result.fail(Kind.CONFLICT, "Already exists: " + location);
            }
            final var full = room(key, bytes.length);
            if (full != null) {
                return Result.err(full);
            }
            put(key, bytes.clone());
        }
        return injected.isEmpty() ? Result.ok(null) : Result.err(injected.get().error());
    }

    /**
     * Store {@code text} as UTF-8 at {@code location}, replacing what is there: how a caller puts a CSV or JSON
     * string, or any other text, where a format's read can find it. It is an ordinary {@link #create} and
     * {@link Output#commit}, so the limit and faults apply as to any write.
     *
     * @param location where to store it
     * @param text     the text
     * @return Ok, or an Err as {@link #create} or {@link Output#commit} gives (LIMIT past the store's limit)
     */
    public Result<Void, ErrorDetails> put(final Location location, final String text) {
        Objects.requireNonNull(text, "text");
        final var created = create(location);
        if (!(created instanceof Ok<Output, ErrorDetails>(var output))) {
            return created.cast();
        }
        final var written = output.write(text.getBytes(StandardCharsets.UTF_8));
        if (!written.ok()) {
            output.abort();
            return written;
        }
        return output.commit();
    }

    /**
     * The object at {@code location} as UTF-8 text: how a caller reads back a CSV or JSON file a frame wrote here.
     *
     * @param location the object
     * @return the text, or MISSING for no object, CORRUPT for bytes that are not UTF-8, or an Err as {@link #open}
     * gives
     */
    public Result<String, ErrorDetails> text(final Location location) {
        final var opened = open(location);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        try (input) {
            final var read = input.read(0, (int) input.length());
            if (!(read instanceof Ok<byte[], ErrorDetails>(var bytes))) {
                return read.cast();
            }
            final var decoder = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT);
            return Result.ok(decoder.decode(ByteBuffer.wrap(bytes)).toString());
        } catch (final CharacterCodingException error) {
            return Result.fail(Kind.CORRUPT, "Not UTF-8 text: " + location, error);
        }
    }

    @Override
    public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
        final Result<Entry, ErrorDetails> invalid = Checks.scheme(this, prefix);
        if (invalid != null) {
            return Stream.of(invalid);
        }
        final var injected = fault(Fault.Operation.LIST, prefix);
        if (injected.isPresent()) {
            return Stream.of(Result.err(injected.get().error()));
        }
        final var start = prefix.path().isEmpty() ? key(prefix) : key(prefix) + "/";
        final var entries = new ArrayList<Result<Entry, ErrorDetails>>();
        final var seen = new HashSet<String>();
        // A snapshot, so the caller may write while it consumes the listing.
        synchronized (this) {
            for (final var object : objects.tailMap(start, true).entrySet()) {
                if (!object.getKey().startsWith(start)) {
                    break;
                }
                final var rest = object.getKey().substring(start.length());
                final var stored = object.getValue();
                final var slash = rest.indexOf('/');
                if (recursive || slash < 0) {
                    entries.add(Result.ok(Entry.object(prefix.child(rest).value(), stored.bytes.length,
                            stored.modified)));
                } else if (seen.add(rest.substring(0, slash))) {
                    entries.add(Result.ok(Entry.directory(prefix.child(rest.substring(0, slash)).value(),
                            stored.modified)));
                }
            }
        }
        return entries.stream();
    }

    @Override
    public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
        final Result<Optional<Entry>, ErrorDetails> invalid = Checks.scheme(this, location);
        if (invalid != null) {
            return invalid;
        }
        final var injected = fault(Fault.Operation.STAT, location);
        if (injected.isPresent()) {
            return Result.err(injected.get().error());
        }
        final Stored stored;
        synchronized (this) {
            stored = objects.get(key(location));
        }
        return Result.ok(stored == null ? Optional.empty()
                : Optional.of(Entry.object(location, stored.bytes.length, stored.modified)));
    }

    @Override
    public Result<Void, ErrorDetails> delete(final Location location) {
        final Result<Void, ErrorDetails> invalid = Checks.scheme(this, location);
        if (invalid != null) {
            return invalid;
        }
        final var injected = fault(Fault.Operation.DELETE, location);
        if (injected.isPresent() && !injected.get().applied()) {
            return Result.err(injected.get().error());
        }
        synchronized (this) {
            final var removed = objects.remove(key(location));
            if (removed != null) {
                used -= removed.bytes.length;
            }
        }
        return injected.isEmpty() ? Result.ok(null) : Result.err(injected.get().error());
    }

    @Override
    public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
        final Result<Location, ErrorDetails> invalid = Checks.scheme(this, location);
        if (invalid != null) {
            return invalid;
        }
        if (root.contains(location)) {
            return Result.ok(location);
        }
        return Result.fail(Kind.DENIED, "Access denied: " + location + " is outside " + root);
    }

    private record Stored(byte[] bytes, Instant modified) {
    }

    /**
     * A read handle over an object's bytes, which are never changed once stored.
     */
    private final class MemoryInput implements Input {

        private final Location location;
        private final byte[] bytes;

        MemoryInput(final Location location, final byte[] bytes) {
            this.location = location;
            this.bytes = bytes;
        }

        @Override
        public long length() {
            return bytes.length;
        }

        @Override
        public Result<byte[], ErrorDetails> read(final long offset, final int count) {
            final Result<byte[], ErrorDetails> outside = Checks.range(offset, count, bytes.length);
            if (outside != null) {
                return outside;
            }
            final var injected = fault(Fault.Operation.READ, location);
            if (injected.isPresent()) {
                return Result.err(injected.get().error());
            }
            final var start = (int) offset;
            return Result.ok(Arrays.copyOfRange(bytes, start, (int) Math.min((long) start + count, bytes.length)));
        }

        @Override
        public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
            final var failed = new boolean[1];
            return Stream.iterate(offset, start -> start < bytes.length && !failed[0], start -> start + CHUNK)
                    .map(start -> {
                        final var chunk = read(start, CHUNK);
                        failed[0] = !chunk.ok();
                        return chunk;
                    });
        }

        @Override
        public void close() {
        }
    }

    /**
     * A buffered write, published into the store on commit.
     */
    private final class MemoryOutput implements Output {

        private final Location location;
        private final String key;
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private ErrorDetails failure;
        private boolean done;

        MemoryOutput(final Location location) {
            this.location = location;
            this.key = key(location);
        }

        @Override
        public long position() {
            return buffer.size();
        }

        @Override
        public Result<Void, ErrorDetails> write(final byte[] bytes) {
            if (failure != null) {
                return Result.err(failure);
            }
            if (done) {
                return Result.fail(Kind.INVALID, "Write after commit: " + location);
            }
            final var injected = fault(Fault.Operation.WRITE, location);
            if (injected.isPresent()) {
                failure = injected.get().error();
                return Result.err(failure);
            }
            final ErrorDetails full;
            synchronized (MemoryStorage.this) {
                full = room(key, position() + bytes.length);
            }
            if (full != null) {
                failure = full;
                return Result.err(failure);
            }
            buffer.writeBytes(bytes);
            return Result.ok(null);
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
            // Every failure is kept, so a repeated commit repeats it rather than reporting an unpublished write as
            // done.
            final var injected = fault(Fault.Operation.COMMIT, location);
            if (injected.isPresent() && !injected.get().applied()) {
                failure = injected.get().error();
                return Result.err(failure);
            }
            final var bytes = buffer.toByteArray();
            buffer.reset();
            synchronized (MemoryStorage.this) {
                final var full = room(key, bytes.length);
                if (full != null) {
                    failure = full;
                    return Result.err(failure);
                }
                put(key, bytes);
            }
            if (injected.isPresent()) {
                failure = injected.get().error();
                return Result.err(failure);
            }
            return Result.ok(null);
        }

        @Override
        public void abort() {
            // A commit after an abort publishes nothing, so it fails.
            if (!done && failure == null) {
                failure = new ErrorDetails(Kind.INVALID, "Close after abort: " + location);
            }
            done = true;
            buffer.reset();
        }

        @Override
        public void close() {
            // A write never committed is abandoned, so a throw inside try-with-resources publishes nothing; after a
            // commit or an abort there is nothing to do (abort does nothing then).
            abort();
        }
    }
}
