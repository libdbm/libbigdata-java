package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.storage.Decision;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.TransactionLog;
import com.libdbm.bigdata.storage.internal.Prepares;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * The prepared writes a statement's reads follow, from the engine's transaction log, listed once per statement at the
 * first read that asks: of a committed transaction, each not yet applied; of an undecided one, each. An aborted one
 * changes nothing to read, and a blocked table is read as it is: its version holds another writer's commit. A format
 * reads a table such a write names as the write leaves it ({@link Seen#committed}), or, for an undecided transaction
 * whose write landed after the listing, as it was before the write: the transaction has not happened for the
 * statement.
 */
public final class Followed {

    private static final ScopedValue<Followed> CURRENT = ScopedValue.newInstance();

    private final TransactionLog log;
    // By key, listed at the first read that asks; null until then.
    private Map<String, Seen> seen;

    /**
     * A prepared write a read follows.
     *
     * @param committed whether its transaction is committed
     * @param entry     its record entry: the table's key, kind and backend, and the write's token
     */
    public record Seen(boolean committed, Map<String, Object> entry) {

        /**
         * The prepared write's token.
         *
         * @return the token
         */
        @SuppressWarnings("unchecked")
        public Map<String, Object> token() {
            return (Map<String, Object>) entry.get("token");
        }

        /**
         * The file the write's commit writes.
         *
         * @return the file
         */
        public Location file() {
            return Malformed.unwrap(Location.parse((String) token().get("location")));
        }

        /**
         * Whether the read follows the write: its transaction is committed, or its write landed, which a read of an
         * undecided one reads as before it.
         *
         * @param storage where the table is
         * @return whether it does, or the failure reading the file
         */
        public Result<Boolean, ErrorDetails> followed(final Storage storage) {
            return committed ? Result.ok(true) : landed(storage);
        }

        /**
         * Whether the write's commit landed: its file holds the staged content.
         *
         * @param storage where the table is
         * @return whether it did, or the failure reading the file
         */
        public Result<Boolean, ErrorDetails> landed(final Storage storage) {
            return bytes(storage, file()).map(bytes -> bytes.isPresent() && hash(bytes.get()).equals(token().get(
                    "sha256")));
        }

        /**
         * The content the write commits: its staged object, or the file once it landed.
         *
         * @param storage where the table is
         * @return the content, or MISSING when neither is there
         */
        public Result<String, ErrorDetails> recorded(final Storage storage) {
            final var file = file();
            return Prepares.staged(file, (String) token().get("id")).then(staged -> bytes(storage, staged)).then(
                    staged -> staged.isPresent() ? Result.ok(staged) : bytes(storage, file)).then(
                            bytes -> bytes
                                    .isPresent() ? Result.ok(new String(bytes.get(), StandardCharsets.UTF_8))
                                            : Result.fail(Kind.MISSING, "The prepared write of " + file
                                                    + " is gone, and " + file + " is not written"));
        }
    }

    /**
     * The writes {@code log} holds, listed at the first read that asks.
     *
     * @param log the engine's transaction log
     */
    public Followed(final TransactionLog log) {
        this.log = log;
    }

    /**
     * Run {@code body} as a statement whose reads follow {@code followed}.
     *
     * @param followed the writes to follow, or null for none
     * @param body     the statement
     * @param <T>      what the statement gives
     * @return what it gives
     */
    public static <T> T run(final Followed followed, final Supplier<T> body) {
        return followed == null ? body.get() : ScopedValue.where(CURRENT, followed).call(body::get);
    }

    /**
     * The writes the running statement's reads follow.
     *
     * @return them, or empty on an engine with no log
     */
    public static Optional<Followed> current() {
        return CURRENT.isBound() ? Optional.of(CURRENT.get()) : Optional.empty();
    }

    /**
     * The write a read of the table at {@code root} follows.
     *
     * @param root the table's root
     * @return the write, empty for none, or the failure listing the log
     */
    public synchronized Result<Optional<Seen>, ErrorDetails> seen(final Location root) {
        if (seen == null) {
            final var listed = list();
            if (!listed.ok()) {
                return listed.cast();
            }
            seen = listed.value();
        }
        return Result.ok(Optional.ofNullable(seen.get(root.toString())));
    }

    private Result<Map<String, Seen>, ErrorDetails> list() {
        return Malformed.caught(() -> {
            final var found = new HashMap<String, Seen>();
            try (var pending = log.pending()) {
                pending.map(Malformed::unwrap).forEach(logged -> {
                    final var decision = logged.decision().orElse(null);
                    if (decision == Decision.ABORTED || logged.prepared().isEmpty()) {
                        return;
                    }
                    final var participants = logged.prepared().get().get("participants") instanceof List<?> list
                            ? list : List.of();
                    for (final var item : participants) {
                        @SuppressWarnings("unchecked")
                        final var entry = (Map<String, Object>) item;
                        final var key = (String) entry.get("key");
                        if (entry.get("token") == null || logged.applied().contains(key) || logged.blocked()
                                .contains(key)) {
                            continue;
                        }
                        found.put(key, new Seen(decision == Decision.COMMITTED, entry));
                    }
                });
            }
            return Result.ok(found);
        });
    }

    /**
     * The content of {@code location} in {@code storage}.
     *
     * @param storage where it is
     * @param location the file
     * @return the content, empty when it is not there, or the failure reading it
     */
    public static Result<Optional<byte[]>, ErrorDetails> bytes(final Storage storage, final Location location) {
        final var opened = storage.open(location);
        if (!opened.ok()) {
            return opened.error().kind() == Kind.MISSING ? Result.ok(Optional.empty()) : opened.cast();
        }
        try (var input = opened.value()) {
            return input.read(0, (int) input.length()).map(Optional::of);
        }
    }

    private static String hash(final byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (final NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }
}
