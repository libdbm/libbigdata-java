package com.libdbm.bigdata.storage.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Pending;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * {@link Storage#prepare} and {@link Storage#resume} on any storage, moving a staged object into place through a
 * {@link Mover}.
 */
public final class Prepares {

    private static final Pattern NAME = Pattern.compile("^[A-Za-z0-9_-]+$");

    private Prepares() {
    }

    /**
     * How a store moves a staged object into place.
     */
    public interface Mover {

        /**
         * Replaces {@code target} with {@code staged}'s content, whole or not at all; may leave {@code staged} in
         * place.
         *
         * @param staged the staged object
         * @param target the object to replace
         * @return Ok, or an Err of kind INDETERMINATE when a reply was lost
         */
        Result<Void, ErrorDetails> replace(Location staged, Location target);

        /**
         * Creates {@code target} holding {@code bytes}, {@code staged}'s content, only if it does not exist; may
         * leave {@code staged} in place.
         *
         * @param staged the staged object
         * @param target the object to create
         * @param bytes  the content
         * @return Ok, or an Err of kind CONFLICT when the target is taken, or of kind INDETERMINATE when a reply was
         * lost
         */
        Result<Void, ErrorDetails> create(Location staged, Location target, byte[] bytes);
    }

    /**
     * The mover any storage has: a replace streams the staged object to the target through {@link Storage#create},
     * and a create is {@link Storage#publish}.
     *
     * @param storage the storage
     * @return the mover
     */
    public static Mover copier(final Storage storage) {
        return new Mover() {
            @Override
            public Result<Void, ErrorDetails> replace(final Location staged, final Location target) {
                final var opened = storage.open(staged);
                if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
                    return opened.cast();
                }
                try (input; var chunks = input.stream()) {
                    final var created = storage.create(target);
                    if (!(created instanceof Ok<Output, ErrorDetails>(var output))) {
                        return created.cast();
                    }
                    try (output) {
                        final var iterator = chunks.iterator();
                        while (iterator.hasNext()) {
                            final var written = iterator.next().then(output::write);
                            if (!written.ok()) {
                                return written;
                            }
                        }
                        return output.commit();
                    }
                }
            }

            @Override
            public Result<Void, ErrorDetails> create(final Location staged, final Location target,
                    final byte[] bytes) {
                return storage.publish(target, bytes);
            }
        };
    }

    /**
     * The staged object of a write of {@code target} by transaction {@code id}: a sibling whose leading dot keeps it
     * out of readers' listings.
     *
     * @param target the write's target
     * @param id     the transaction
     * @return {@code .<name>.<id>.staged} beside the target, or an Err of kind INVALID for an id that is not letters,
     * digits, {@code -} and {@code _}
     */
    public static Result<Location, ErrorDetails> staged(final Location target, final String id) {
        if (id == null || !NAME.matcher(id).matches()) {
            return Result.fail(Kind.INVALID, "A transaction id must be letters, digits, \"-\" and \"_\": \"" + id
                    + "\"");
        }
        return target.parent().child("." + target.name() + "." + id + ".staged");
    }

    /**
     * {@link Storage#prepare} on {@code storage}, moving through {@code mover}.
     *
     * @param storage   the storage
     * @param target    the write's target
     * @param id        the transaction
     * @param exclusive whether the commit creates the target only if absent
     * @param mover     how the staged object moves into place
     * @return the pending write, or the failure
     */
    public static Result<Pending, ErrorDetails> prepare(final Storage storage, final Location target,
            final String id, final boolean exclusive, final Mover mover) {
        return staged(target, id).then(staged -> storage.create(staged)
                .map(output -> new Staging(output, new Write(storage, mover, target, staged, id, exclusive, null))));
    }

    /**
     * {@link Storage#resume} on {@code storage}, moving through {@code mover}.
     *
     * @param storage the storage
     * @param token   a {@link Prepared#token}
     * @param mover   how the staged object moves into place
     * @return the write, or an Err of kind INVALID for a token of another storage, or none
     */
    public static Result<Prepared, ErrorDetails> resume(final Storage storage, final Map<String, Object> token,
            final Mover mover) {
        if (!(token.get("location") instanceof String location && token.get("id") instanceof String id
                && token.get("exclusive") instanceof Boolean exclusive
                && token.get("sha256") instanceof String hash)) {
            return Result.fail(Kind.INVALID, "Not a prepared write's token: " + token);
        }
        return Location.parse(location).then(target -> {
            if (!target.scheme().equals(storage.scheme())) {
                return Result.fail(Kind.INVALID, "A token of a write to " + target + ", which " + storage.scheme()
                        + " storage does not hold");
            }
            return staged(target, id).map(staged -> new Write(storage, mover, target, staged, id, exclusive, hash));
        });
    }

    private static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (final NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required of every Java platform", error);
        }
    }

    /**
     * A pending write: the staged object's output, hashing what it writes.
     */
    private static final class Staging implements Pending {

        private final Output output;
        private final Write write;
        private final MessageDigest digest = digest();

        Staging(final Output output, final Write write) {
            this.output = output;
            this.write = write;
        }

        @Override
        public Result<Void, ErrorDetails> write(final byte[] bytes) {
            final var written = output.write(bytes);
            if (written.ok()) {
                digest.update(bytes);
            }
            return written;
        }

        @Override
        public long position() {
            return output.position();
        }

        @Override
        public Result<Prepared, ErrorDetails> stage() {
            return output.commit().map(ignored -> write.hashed(HexFormat.of().formatHex(digest.digest())));
        }

        @Override
        public void abort() {
            output.abort();
        }

        @Override
        public void close() {
            output.close();
        }
    }

    /**
     * A staged write, recognised at its target by the SHA-256 of its content.
     */
    private record Write(Storage storage, Mover mover, Location location, Location staged, String id,
            boolean exclusive, String hash) implements Prepared {

        Write hashed(final String value) {
            return new Write(storage, mover, location, staged, id, exclusive, value);
        }

        @Override
        public Map<String, Object> token() {
            final var token = new LinkedHashMap<String, Object>();
            token.put("location", location.toString());
            token.put("id", id);
            token.put("exclusive", exclusive);
            token.put("sha256", hash);
            return token;
        }

        @Override
        public Result<Void, ErrorDetails> commit() {
            final var entry = storage.stat(staged);
            if (!entry.ok()) {
                return entry.cast();
            }
            if (entry.value().isEmpty()) {
                return committed().then(mine -> mine ? Result.ok(null)
                        : Result.fail(Kind.MISSING, "The staged write of " + location + " is gone, and " + location
                                + " is not it: the write was aborted, or its staged object deleted"));
            }
            final var moved = exclusive ? read(staged).then(bytes -> hash(bytes).equals(hash)
                    ? mover.create(staged, location, bytes)
                    : Result.fail(Kind.CORRUPT, "The staged write of " + location + " is not what was staged"))
                    : mover.replace(staged, location);
            if (!moved.ok()) {
                final var kind = moved.error().kind();
                if (kind != Kind.CONFLICT && kind != Kind.INDETERMINATE) {
                    return moved;
                }
                // Taken by this write's own earlier commit, or landed after all.
                final var mine = committed();
                if (!mine.ok()) {
                    return mine.cast();
                }
                if (!mine.value()) {
                    return moved;
                }
            }
            return storage.delete(staged);
        }

        @Override
        public Result<Void, ErrorDetails> abort() {
            return storage.delete(staged);
        }

        @Override
        public Result<Boolean, ErrorDetails> committed() {
            final var entry = storage.stat(location);
            if (!entry.ok()) {
                return entry.cast();
            }
            if (entry.value().isEmpty()) {
                return Result.ok(false);
            }
            final var opened = storage.open(location);
            if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
                return opened.cast();
            }
            final var digest = digest();
            try (input; var chunks = input.stream()) {
                final var iterator = chunks.iterator();
                while (iterator.hasNext()) {
                    final var chunk = iterator.next();
                    if (!chunk.ok()) {
                        return chunk.cast();
                    }
                    digest.update(chunk.value());
                }
            }
            return Result.ok(HexFormat.of().formatHex(digest.digest()).equals(hash));
        }

        private Result<byte[], ErrorDetails> read(final Location object) {
            final var opened = storage.open(object);
            if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
                return opened.cast();
            }
            try (input) {
                return input.read(0, Math.toIntExact(input.length()));
            }
        }

        private static String hash(final byte[] bytes) {
            return HexFormat.of().formatHex(digest().digest(bytes));
        }
    }
}
