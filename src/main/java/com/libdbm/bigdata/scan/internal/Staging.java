package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Pending;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * {@code inner} as a transaction sees it: a file it creates is staged as transaction {@code id}'s prepared write
 * ({@link Storage#prepare}, replacing the file when it commits), which {@code keep} is given once the write closes;
 * and a location with a staged write reads, and lists, as its staged object. Everything else is {@code inner}'s.
 */
public final class Staging implements Storage {

    private final Storage inner;
    private final String id;
    private final Supplier<List<Prepared>> staged;
    private final Consumer<Prepared> keep;

    /**
     * {@code inner} as transaction {@code id} sees it.
     *
     * @param inner  the storage
     * @param id     the transaction
     * @param staged the writes the transaction staged, the latest of a location last
     * @param keep   takes each write the transaction stages
     */
    public Staging(final Storage inner, final String id, final Supplier<List<Prepared>> staged,
            final Consumer<Prepared> keep) {
        this.inner = Objects.requireNonNull(inner, "inner");
        this.id = Objects.requireNonNull(id, "id");
        this.staged = Objects.requireNonNull(staged, "staged");
        this.keep = Objects.requireNonNull(keep, "keep");
    }

    /**
     * The latest staged write of {@code location}, or null.
     */
    private Prepared write(final Location location) {
        Prepared found = null;
        for (final var write : staged.get()) {
            if (write.location().equals(location)) {
                found = write;
            }
        }
        return found;
    }

    @Override
    public String scheme() {
        return inner.scheme();
    }

    /**
     * A staged location opens its staged object; once a commit has moved it, between a look and the open, the
     * location itself, which now holds the same content.
     */
    @Override
    public Result<Input, ErrorDetails> open(final Location location) {
        final var write = write(location);
        if (write == null) {
            return inner.open(location);
        }
        final var opened = inner.open(write.staged());
        return !opened.ok() && opened.error().kind() == Kind.MISSING ? inner.open(location) : opened;
    }

    @Override
    public Result<Output, ErrorDetails> create(final Location location) {
        return inner.prepare(location, id, false).map(pending -> new Staged(pending, keep));
    }

    @Override
    public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
        return inner.publish(location, bytes);
    }

    /**
     * {@code inner}'s entries, and the staged writes under {@code prefix} it does not list: a file the transaction
     * created is there for it alone.
     */
    @Override
    public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
        final var listed = new HashSet<Location>();
        final var own = inner.list(prefix, recursive).peek(result -> {
            if (result.ok()) {
                listed.add(result.value().location());
            }
        });
        final Supplier<Stream<Result<Entry, ErrorDetails>>> added = () -> staged.get().stream()
                .map(Prepared::location).distinct().filter(location -> prefix.within(location).filter(name -> !name
                        .isEmpty() && (recursive || !name.contains("/"))).isPresent() && !listed.contains(location))
                .map(this::stat).filter(found -> !found.ok() || found.value().isPresent()).map(found -> found.map(
                        Optional::get));
        return Stream.concat(own, Stream.of(added).flatMap(Supplier::get)).onClose(own::close);
    }

    @Override
    public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
        final var write = write(location);
        if (write == null) {
            return inner.stat(location);
        }
        final var found = inner.stat(write.staged());
        if (found.ok() && found.value().isEmpty()) {
            return inner.stat(location);
        }
        return found.map(entry -> entry.map(object -> new Entry(location, object.size(), object.modified(), false,
                object.tag())));
    }

    /**
     * Deletes through {@code inner}, except a location with a staged write, which is UNSUPPORTED: the transaction has
     * no staged delete, so the staged write stays, and is read and committed unchanged.
     */
    @Override
    public Result<Void, ErrorDetails> delete(final Location location) {
        if (write(location) == null) {
            return inner.delete(location);
        }
        return Result.fail(Kind.UNSUPPORTED, "A file a transaction staged cannot be deleted within it: " + location);
    }

    @Override
    public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
        return inner.confine(root, location);
    }

    @Override
    public Result<Pending, ErrorDetails> prepare(final Location location, final String id, final boolean exclusive) {
        return inner.prepare(location, id, exclusive);
    }

    @Override
    public Result<Prepared, ErrorDetails> resume(final Map<String, Object> token) {
        return inner.resume(token);
    }

    /**
     * A pending write as the output a format's writer writes, whose commit stages it and gives its prepared write to
     * {@code keep}.
     */
    private record Staged(Pending pending, Consumer<Prepared> keep) implements Output {

        @Override
        public Result<Void, ErrorDetails> write(final byte[] bytes) {
            return pending.write(bytes);
        }

        @Override
        public long position() {
            return pending.position();
        }

        @Override
        public Result<Void, ErrorDetails> commit() {
            return pending.stage().map(prepared -> {
                keep.accept(prepared);
                return null;
            });
        }

        @Override
        public void abort() {
            pending.abort();
        }

        @Override
        public void close() {
            pending.close();
        }
    }
}
