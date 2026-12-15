package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.util.JSON;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * A {@link TransactionLog} kept under a root on any storage: each step is one create-if-absent
 * {@link Storage#publish}, so the first writer of a record wins and no record is ever half written. Under the root,
 * for transaction {@code <id>}:
 *
 * <ul>
 *   <li>{@code <id>/lease/<expiry>}, one per renewal, its expiry in milliseconds since the epoch in the name, padded
 *       to 16 digits, the latest the one that holds;</li>
 *   <li>{@code <id>/intent.json} and {@code <id>/prepared.json}, the records;</li>
 *   <li>{@code <id>/decision}, {@code committed} or {@code aborted};</li>
 *   <li>{@code <id>/applied/<hash>} and {@code <id>/blocked/<hash>}, one per key, holding the key, named by its
 *       SHA-256 so any key makes a valid object name;</li>
 *   <li>{@code <id>/resolved/<hash>}, one per key, holding the key and its resolution as JSON;</li>
 *   <li>{@code <id>/finished}, written before the rest but the decision are deleted, and deleted with the decision
 *       by {@link #compact} once it is older than {@link #grace}, so a late write of a decided transaction never
 *       decides it again;</li>
 *   <li>{@code locks/<hash>/<n>}, lock {@code n} of a key, padded to 20 digits, holding its holder's id, named by the
 *       key's SHA-256; a lock is taken by publishing the number after the last, once the last's holder is done, and
 *       all but the last two are deleted.</li>
 * </ul>
 *
 * <p>The layout is the Dart library's, so a log written by either is read by the other. The engines sharing a log
 * should agree on its lease. A publish whose reply is lost (INDETERMINATE) is reported, not retried, apart from a
 * decision, which is read back: the decision there, whoever wrote it, is the one that holds.
 */
public final class StorageTransactionLog implements TransactionLog {

    private static final Duration DAY = Duration.ofHours(24);
    private static final Duration LONGEST = Duration.ofMillis(500);

    private static final String LEASE = "lease";
    private static final String LOCKS = "locks";
    private static final String INTENT = "intent.json";
    private static final String PREPARED = "prepared.json";
    private static final String DECISION = "decision";
    private static final String APPLIED = "applied";
    private static final String BLOCKED = "blocked";
    private static final String RESOLVED = "resolved";
    private static final String FINISHED = "finished";

    private final Storage storage;
    private final Location root;
    private final Duration lease;
    private final InstantSource clock;

    /**
     * A log under {@code root} in {@code storage}, with a five-minute lease by the system clock.
     *
     * @param storage the storage
     * @param root    the log's root
     */
    public StorageTransactionLog(final Storage storage, final Location root) {
        this(storage, root, Duration.ofMinutes(5));
    }

    /**
     * A log under {@code root} in {@code storage}, with {@code lease} by the system clock.
     *
     * @param storage the storage
     * @param root    the log's root
     * @param lease   how long a lease lasts from an intent or a renewal
     */
    public StorageTransactionLog(final Storage storage, final Location root, final Duration lease) {
        this(storage, root, lease, InstantSource.system());
    }

    /**
     * A log under {@code root} in {@code storage}, with {@code lease} by {@code clock}.
     *
     * @param storage the storage
     * @param root    the log's root
     * @param lease   how long a lease lasts from an intent or a renewal
     * @param clock   what leases are measured by
     */
    public StorageTransactionLog(final Storage storage, final Location root, final Duration lease,
            final InstantSource clock) {
        this.storage = Objects.requireNonNull(storage, "storage");
        this.root = Objects.requireNonNull(root, "root");
        this.lease = Objects.requireNonNull(lease, "lease");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public Duration lease() {
        return lease;
    }

    /**
     * How long a finished transaction's tombstone is kept: 24 hours, or ten leases when that is longer, so a late
     * write of the transaction still finds it finished.
     *
     * @return the grace period
     */
    public Duration grace() {
        final var leases = lease.multipliedBy(10);
        return leases.compareTo(DAY) > 0 ? leases : DAY;
    }

    /**
     * Deletes what is left of each transaction finished more than {@link #grace} ago, by its tombstone's modification
     * time on the storage, its tombstone last, so {@link #pending} lists recent history only. A transaction not
     * finished is never touched.
     *
     * @return the number removed, or the failure
     */
    public Result<Integer, ErrorDetails> compact() {
        return Malformed.capture(() -> {
            final var cutoff = clock.instant().minus(grace());
            final var folders = new TreeMap<String, List<Entry>>();
            for (final var entry : entries(root)) {
                final var relative = root.within(entry.location()).orElse("");
                final var slash = relative.indexOf('/');
                if (slash > 0) {
                    folders.computeIfAbsent(relative.substring(0, slash), ignored -> new ArrayList<>()).add(entry);
                }
            }
            var count = 0;
            for (final var folder : folders.entrySet()) {
                if (folder.getKey().equals(LOCKS)) {
                    continue;
                }
                final var finished = at(folder.getKey(), FINISHED);
                final var tombstone = folder.getValue().stream().filter(entry -> entry.location().equals(finished))
                        .findFirst();
                if (tombstone.isEmpty() || !tombstone.get().modified().isBefore(cutoff)) {
                    continue;
                }
                for (final var entry : folder.getValue()) {
                    if (!entry.location().equals(finished)) {
                        Malformed.unwrap(storage.delete(entry.location()));
                    }
                }
                Malformed.unwrap(storage.delete(finished));
                count++;
            }
            return count;
        });
    }

    @Override
    public Result<Void, ErrorDetails> intend(final String id, final Map<String, Object> intent) {
        return renew(id).then(ignored -> record(id, INTENT, intent));
    }

    @Override
    public Result<Void, ErrorDetails> renew(final String id) {
        final var refused = refused(id);
        if (refused != null) {
            return Result.err(refused);
        }
        final var expiry = clock.instant().plus(lease).toEpochMilli();
        return created(storage.publish(at(id, LEASE + "/" + padded(expiry, 16)), new byte[0]));
    }

    @Override
    public Result<Void, ErrorDetails> lock(final String id, final Collection<String> keys, final Duration wait,
            final Function<Logged, Result<Void, ErrorDetails>> forward) {
        final var refused = refused(id);
        if (refused != null) {
            return Result.err(refused);
        }
        return Malformed.capture(() -> {
            final var waiting = new Waiting(System.nanoTime(), System.nanoTime());
            for (final var key : new TreeSet<>(keys)) {
                take(id, key, waiting, wait, forward);
            }
            return null;
        });
    }

    /**
     * When a lock call started, and when its transaction's lease was last renewed.
     */
    private static final class Waiting {

        private final long start;
        private long renewed;

        Waiting(final long start, final long renewed) {
            this.start = start;
            this.renewed = renewed;
        }

        Duration elapsed() {
            return Duration.ofNanos(System.nanoTime() - start);
        }

        Duration since() {
            return Duration.ofNanos(System.nanoTime() - renewed);
        }
    }

    /**
     * Takes the lock of {@code key} for {@code id} within {@code wait} of the call's start. While it waits, the lease
     * of {@code id} is renewed each third of a lease, so no other engine takes it for one whose process stopped.
     */
    private void take(final String id, final String key, final Waiting waiting, final Duration wait,
            final Function<Logged, Result<Void, ErrorDetails>> forward) {
        final var folder = child(root, LOCKS + "/" + hash(key));
        var delay = Duration.ofMillis(10);
        while (true) {
            final var locks = new TreeMap<Long, Location>();
            for (final var entry : list(folder, false)) {
                final var name = entry.location().name();
                if (!name.isEmpty() && name.chars().allMatch(Character::isDigit)) {
                    locks.put(Long.parseLong(name), entry.location());
                }
            }
            final var last = locks.isEmpty() ? null : locks.lastKey();
            if (last != null) {
                // A lock two later takers pruned since the listing: list again.
                final var bytes = gone(() -> read(locks.get(last)));
                if (bytes == null) {
                    continue;
                }
                final var holder = new String(bytes, StandardCharsets.UTF_8);
                if (holder.equals(id)) {
                    return;
                }
                final var logged = load(holder);
                if (logged != null && logged.blocked().contains(key) && !logged.applied().contains(key)) {
                    throw new Malformed(new ErrorDetails(Kind.CONFLICT, key + " is blocked by transaction " + holder
                            + ": a commit made outside the transaction log conflicts with it; resolve it with "
                            + "SQLEngine.resolve"));
                }
                if (holds(holder, logged, forward)) {
                    if (wait != null && waiting.elapsed().compareTo(wait) >= 0) {
                        throw new Malformed(new ErrorDetails(Kind.CONFLICT, "The lock of " + key
                                + " is held by transaction " + holder));
                    }
                    if (waiting.since().multipliedBy(3).compareTo(lease) >= 0) {
                        Malformed.unwrap(renew(id));
                        waiting.renewed = System.nanoTime();
                    }
                    sleep(delay, key);
                    // At most half a second, and a third of a lease, so a renewal is never late.
                    final var third = lease.dividedBy(3);
                    final var most = third.compareTo(LONGEST) < 0 ? third : LONGEST;
                    final var doubled = delay.multipliedBy(2);
                    delay = doubled.compareTo(most) > 0 ? most : doubled;
                    continue;
                }
            }
            final var next = (last == null ? -1 : last) + 1;
            final var published = storage.publish(child(folder, padded(next, 20)),
                    id.getBytes(StandardCharsets.UTF_8));
            if (published.ok()) {
                for (final var lock : locks.entrySet()) {
                    if (lock.getKey() < next - 1) {
                        Malformed.unwrap(storage.delete(lock.getValue()));
                    }
                }
                return;
            }
            if (published.error().kind() != Kind.CONFLICT) {
                throw new Malformed(published.error());
            }
            // Another took it first.
        }
    }

    private static void sleep(final Duration delay, final String key) {
        try {
            Thread.sleep(delay);
        } catch (final InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new Malformed(new ErrorDetails(Kind.CANCELLED, "Interrupted while waiting for the lock of " + key));
        }
    }

    /**
     * Whether {@code holder} still holds its locks: not finished, not aborted, and, past its lease, neither aborted
     * now nor finished by {@code forward}.
     */
    private boolean holds(final String holder, final Logged logged,
            final Function<Logged, Result<Void, ErrorDetails>> forward) {
        if (logged == null) {
            return false;
        }
        var decision = logged.decision();
        if (decision.equals(Optional.of(Decision.ABORTED))) {
            return false;
        }
        if (logged.lease().isPresent() && logged.lease().get().isAfter(clock.instant())) {
            return true;
        }
        var current = logged;
        if (decision.isEmpty()) {
            if (Malformed.unwrap(decide(holder, Decision.ABORTED)) == Decision.ABORTED) {
                return false;
            }
            // The holder committed after it was read: read it again, with the prepared record it wrote before its
            // decision.
            current = load(holder);
            if (current == null) {
                return false;
            }
        }
        if (forward == null) {
            return true;
        }
        Malformed.unwrap(forward.apply(current));
        return load(holder) != null;
    }

    /**
     * {@code id} as the log holds it, or null once it is finished. A transaction writes its intent before it takes a
     * lock, so a lock holder with no objects at all is one that {@link #compact} removed.
     */
    private Logged load(final String id) {
        final var folder = child(root, id);
        final var objects = new HashMap<String, Location>();
        for (final var entry : entries(folder)) {
            objects.put(folder.within(entry.location()).orElseThrow(), entry.location());
        }
        if (objects.isEmpty() || objects.containsKey(FINISHED)) {
            return null;
        }
        return settled(id, objects);
    }

    /**
     * {@code id} from its {@code objects}, or null when it was finished since they were listed: only
     * {@link #finish} deletes a record, after it writes {@code finished}, so a record gone between the listing and
     * its read is one being deleted.
     */
    private Logged settled(final String id, final Map<String, Location> objects) {
        try {
            return logged(id, objects);
        } catch (final Malformed failure) {
            if (failure.details().kind() != Kind.MISSING
                    || Malformed.unwrap(storage.stat(at(id, FINISHED))).isEmpty()) {
                throw failure;
            }
            return null;
        }
    }

    /**
     * What {@code read} gives, or null when the object it reads is gone.
     */
    private static byte[] gone(final Supplier<byte[]> read) {
        try {
            return read.get();
        } catch (final Malformed failure) {
            if (failure.details().kind() != Kind.MISSING) {
                throw failure;
            }
            return null;
        }
    }

    @Override
    public Result<Void, ErrorDetails> prepare(final String id, final Map<String, Object> record) {
        final var refused = refused(id);
        if (refused != null) {
            return Result.err(refused);
        }
        return Malformed.caught(() -> {
            open(id);
            if (Malformed.unwrap(storage.stat(at(id, DECISION))).isPresent()) {
                return Result.fail(Kind.CONFLICT, "Transaction " + id + " is already decided");
            }
            return record(id, PREPARED, record);
        });
    }

    @Override
    public Result<Decision, ErrorDetails> decide(final String id, final Decision decision) {
        final var refused = refused(id);
        if (refused != null) {
            return Result.err(refused);
        }
        return Malformed.caught(() -> {
            // An abort needs no intent: a holder may have crashed before it.
            if (decision == Decision.COMMITTED) {
                open(id);
            }
            final var location = at(id, DECISION);
            final var published = storage.publish(location, name(decision).getBytes(StandardCharsets.UTF_8));
            if (published.ok()) {
                return Result.ok(decision);
            }
            final var kind = published.error().kind();
            if (kind != Kind.CONFLICT && kind != Kind.INDETERMINATE) {
                return published.cast();
            }
            final var holds = decided(location);
            return holds == null ? published.cast() : Result.ok(holds);
        });
    }

    @Override
    public Result<Void, ErrorDetails> applied(final String id, final String key) {
        return marked(id, APPLIED, key);
    }

    @Override
    public Result<Void, ErrorDetails> block(final String id, final String key) {
        return marked(id, BLOCKED, key);
    }

    private Result<Void, ErrorDetails> marked(final String id, final String folder, final String key) {
        final var refused = refused(id);
        if (refused != null) {
            return Result.err(refused);
        }
        return created(storage.publish(at(id, folder + "/" + hash(key)), key.getBytes(StandardCharsets.UTF_8)));
    }

    @Override
    public Result<Resolution, ErrorDetails> resolve(final String id, final String key, final Resolution resolution) {
        final var refused = refused(id);
        if (refused != null) {
            return Result.err(refused);
        }
        return Malformed.caught(() -> {
            final var logged = load(id);
            if (logged == null || logged.decision().isEmpty() && logged.intent().isEmpty()) {
                return Result.fail(Kind.MISSING, "No pending transaction " + id);
            }
            if (!logged.blocked().contains(key)) {
                return Result.fail(Kind.INVALID, key + " is not blocked in transaction " + id);
            }
            final var location = at(id, RESOLVED + "/" + hash(key));
            final var record = new LinkedHashMap<String, Object>();
            record.put("key", key);
            record.put("resolution", name(resolution));
            final var published = storage.publish(location, JSON.write(record).getBytes(StandardCharsets.UTF_8));
            if (published.ok()) {
                return Result.ok(resolution);
            }
            final var kind = published.error().kind();
            if (kind != Kind.CONFLICT && kind != Kind.INDETERMINATE) {
                return published.cast();
            }
            return Result.ok(resolution(location).getValue());
        });
    }

    @Override
    public Result<Void, ErrorDetails> finish(final String id) {
        final var refused = refused(id);
        if (refused != null) {
            return Result.err(refused);
        }
        return Malformed.capture(() -> {
            final var finished = at(id, FINISHED);
            final var published = storage.publish(finished, new byte[0]);
            if (!published.ok() && published.error().kind() != Kind.CONFLICT) {
                throw new Malformed(published.error());
            }
            // The decision is kept, so a late decision of the transaction loses to it.
            final var decision = at(id, DECISION);
            for (final var entry : entries(child(root, id))) {
                final var location = entry.location();
                if (!location.equals(finished) && !location.equals(decision)) {
                    Malformed.unwrap(storage.delete(location));
                }
            }
            return null;
        });
    }

    @Override
    public Stream<Result<Logged, ErrorDetails>> pending() {
        final var names = new TreeMap<String, Map<String, Location>>();
        try (var listed = storage.list(root, true)) {
            final var iterator = listed.iterator();
            while (iterator.hasNext()) {
                final var result = iterator.next();
                if (!result.ok()) {
                    return Stream.of(result.cast());
                }
                final var relative = root.within(result.value().location()).orElse("");
                final var slash = relative.indexOf('/');
                if (slash > 0) {
                    names.computeIfAbsent(relative.substring(0, slash), ignored -> new HashMap<>())
                            .put(relative.substring(slash + 1), result.value().location());
                }
            }
        }
        final var found = new ArrayList<Result<Logged, ErrorDetails>>();
        for (final var named : names.entrySet()) {
            final var objects = named.getValue();
            // A record whose intent is not yet visible is still being written.
            if (named.getKey().equals(LOCKS) || objects.containsKey(FINISHED) || !objects.containsKey(INTENT)) {
                continue;
            }
            final var logged = Malformed.capture(() -> settled(named.getKey(), objects));
            if (!logged.ok()) {
                found.add(logged);
                return found.stream();
            }
            if (logged.value() != null) {
                found.add(logged);
            }
        }
        return found.stream();
    }

    /**
     * {@code id} from its {@code objects}, by their names below its folder.
     */
    private Logged logged(final String id, final Map<String, Location> objects) {
        final var intent = objects.get(INTENT);
        final var prepared = objects.get(PREPARED);
        final var decision = objects.get(DECISION);
        final var applied = new HashSet<String>();
        final var blocked = new HashSet<String>();
        final var resolved = new HashMap<String, Resolution>();
        var lease = -1L;
        for (final var object : objects.entrySet()) {
            final var name = object.getKey();
            if (name.startsWith(LEASE + "/")) {
                lease = Math.max(lease, Long.parseLong(name.substring(LEASE.length() + 1)));
            } else if (name.startsWith(APPLIED + "/")) {
                applied.add(text(object.getValue()));
            } else if (name.startsWith(BLOCKED + "/")) {
                blocked.add(text(object.getValue()));
            } else if (name.startsWith(RESOLVED + "/")) {
                final var entry = resolution(object.getValue());
                resolved.put(entry.getKey(), entry.getValue());
            }
        }
        return new Logged(id, intent == null ? Map.of() : json(intent),
                prepared == null ? Optional.empty() : Optional.of(json(prepared)),
                decision == null ? Optional.empty() : Optional.ofNullable(decided(decision)), applied, blocked,
                resolved, lease < 0 ? Optional.empty() : Optional.of(Instant.ofEpochMilli(lease)));
    }

    /**
     * Fails with CONFLICT when {@code id} has no intent: it was finished, and is not written again.
     */
    private void open(final String id) {
        if (Malformed.unwrap(storage.stat(at(id, INTENT))).isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Transaction " + id + " is finished"));
        }
    }

    /**
     * Why {@code id} names no transaction's folder under the root, or null when it does: it is one path segment, and
     * not the locks' folder.
     */
    private static ErrorDetails refused(final String id) {
        return id == null || id.isEmpty() || id.contains("/") || id.equals(".") || id.equals("..")
                || id.equals(LOCKS) ? new ErrorDetails(Kind.INVALID, "Not a transaction id: \"" + id + "\"") : null;
    }

    /**
     * A create-if-absent publish where the object already there is the same record: CONFLICT is Ok.
     */
    private static Result<Void, ErrorDetails> created(final Result<Void, ErrorDetails> published) {
        return !published.ok() && published.error().kind() == Kind.CONFLICT ? Result.ok(null) : published;
    }

    private static String padded(final long number, final int width) {
        final var text = Long.toString(number);
        return "0".repeat(Math.max(0, width - text.length())) + text;
    }

    private static String name(final Enum<?> value) {
        return value.name().toLowerCase(Locale.ROOT);
    }

    /**
     * {@code key}'s SHA-256, which names it in an object's name.
     */
    private static String hash(final String key) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(key.getBytes(StandardCharsets.UTF_8)));
        } catch (final NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is required of every Java platform", error);
        }
    }

    private static Location child(final Location parent, final String name) {
        return Malformed.unwrap(parent.child(name));
    }

    /**
     * {@code name} in transaction {@code id}'s folder.
     */
    private Location at(final String id, final String name) {
        return child(root, id + "/" + name);
    }

    /**
     * Publishes {@code record} as {@code name} of {@code id}.
     */
    private Result<Void, ErrorDetails> record(final String id, final String name, final Map<String, Object> record) {
        return storage.publish(at(id, name), JSON.write(record).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * The decision at {@code location}, or null when there is none.
     */
    private Decision decided(final Location location) {
        if (Malformed.unwrap(storage.stat(location)).isEmpty()) {
            return null;
        }
        final var text = text(location);
        for (final var decision : Decision.values()) {
            if (name(decision).equals(text)) {
                return decision;
            }
        }
        throw Malformed.corrupt("Unknown decision \"" + text + "\" at " + location);
    }

    /**
     * The key and resolution at {@code location}.
     */
    private Map.Entry<String, Resolution> resolution(final Location location) {
        final var json = json(location);
        final var name = json.get("resolution");
        if (!(json.get("key") instanceof String key)) {
            throw Malformed.corrupt("A resolution with no key at " + location);
        }
        for (final var resolution : Resolution.values()) {
            if (name(resolution).equals(name)) {
                return Map.entry(key, resolution);
            }
        }
        throw Malformed.corrupt("Unknown resolution \"" + name + "\" at " + location);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> json(final Location location) {
        if (Malformed.unwrap(JSON.parse(text(location))) instanceof Map<?, ?> map) {
            return (Map<String, Object>) map;
        }
        throw Malformed.corrupt("A record that is no JSON object: " + location);
    }

    private String text(final Location location) {
        return new String(read(location), StandardCharsets.UTF_8);
    }

    private byte[] read(final Location location) {
        try (var input = Malformed.unwrap(storage.open(location))) {
            return Malformed.unwrap(input.read(0, Math.toIntExact(input.length())));
        }
    }

    private List<Entry> entries(final Location prefix) {
        return list(prefix, true);
    }

    private List<Entry> list(final Location prefix, final boolean recursive) {
        final var entries = new ArrayList<Entry>();
        try (var listed = storage.list(prefix, recursive)) {
            listed.forEach(result -> entries.add(Malformed.unwrap(result)));
        }
        return entries;
    }
}
