package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.util.JSON;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * A lock-guarded local registry mapping a table key to its current version and an optional metadata pointer: the
 * fenced compare-and-swap the Delta and Iceberg commit coordinators build on, and an O(1) current pointer for
 * Iceberg. The registry is a JSON file that other writers of the same form can share.
 *
 * <p>Guarantee: fenced compare-and-swap for writers in separate processes sharing a lock-honoring filesystem, and for
 * the threads of one process. It is not a networked catalog: writers on separate hosts without a shared,
 * lock-honoring filesystem need REST, Glue or Hive.
 *
 * @param registry the registry file, on the {@code file} scheme
 */
public record LocalCatalog(Location registry) {

    private static final LocalStorage STORAGE = new LocalStorage();

    /**
     * A catalog whose registry is the local file {@code registry}; a sibling {@code .lock} file guards every
     * read-modify-write. Throws {@link IllegalArgumentException} for a location that is not a local file.
     *
     * @param registry the registry file, on the {@code file} scheme
     */
    public LocalCatalog {
        if (!registry.scheme().equals("file")) {
            throw new IllegalArgumentException("A catalog registry must be a local file: " + registry);
        }
    }

    /**
     * {@code value} as an entry: an object with an integer version and an optional string pointer.
     */
    static Optional<CatalogEntry> decode(final Object value) {
        if (!(value instanceof Map<?, ?> map) || !(map.get("version") instanceof Long version)) {
            return Optional.empty();
        }
        final var pointer = map.get("pointer");
        if (pointer != null && !(pointer instanceof String)) {
            return Optional.empty();
        }
        return Optional.of(new CatalogEntry(version, Optional.ofNullable((String) pointer)));
    }

    /**
     * The registry file.
     *
     * @return its location
     */
    @Override
    public Location registry() {
        return registry;
    }

    private Location sibling(final String name) {
        return registry.parent().child(name).value();
    }

    private Location lock() {
        return sibling(registry.name() + ".lock");
    }

    /**
     * A stable, filesystem-safe lock for one table {@code key}: the FNV-1a hash of its UTF-16 code units, so every
     * writer of one table takes the same lock. A collision only makes two keys share a lock.
     */
    private Location lock(final String key) {
        var hash = 0x811c9dc5L;
        for (var i = 0; i < key.length(); i++) {
            hash = ((hash ^ key.charAt(i)) * 0x01000193L) & 0xFFFFFFFFL;
        }
        return sibling(registry.name() + "." + String.format("%08x", hash) + ".lock");
    }

    /**
     * Runs {@code body} for table {@code key}, holding only that key's lock across the body, so a slow commit of one
     * table does not block others. The registry is read under a brief registry-wide lock, and, when the body puts an
     * entry and returns Ok, re-read and written with only {@code key}'s entry applied under that lock again, so a
     * concurrent commit to a different key is kept. The body must change only {@code key}.
     *
     * @param key  the table key
     * @param body the read-build-publish-record step, given the registry as it stands
     * @param <T>  the body's value type
     * @return what {@code body} returns, or an Err of kind CORRUPT for a registry (or an entry for {@code key}) that
     * does not decode, of kind IO when it cannot be read or written, or of kind TIMEOUT when a lock cannot be
     * taken
     */
    public <T> Result<T, ErrorDetails> guarded(final String key,
            final Function<CatalogTransaction, Result<T, ErrorDetails>> body) {
        return Locks.lock(lock(key), null, () -> {
            // Heal a lost Windows swap first, so a missing file is not read as a fresh, empty registry.
            final var snapshot = Locks.lock(lock(), null, this::healed);
            if (!(snapshot instanceof Ok<Map<String, Object>, ErrorDetails>(var map))) {
                return snapshot.cast();
            }
            final var checked = entry(map, key);
            if (!checked.ok()) {
                return checked.cast();
            }
            final var transaction = new CatalogTransaction(map);
            final var result = body.apply(transaction);
            if (!result.ok() || !transaction.dirty()) {
                return result;
            }
            final var written = Locks.lock(lock(), null, () -> healed().then(current -> {
                current.put(key, transaction.raw(key));
                return write(current);
            }));
            return written.ok() ? result : written.cast();
        });
    }

    private Result<Map<String, Object>, ErrorDetails> healed() {
        final var healed = STORAGE.heal(registry);
        return healed.ok() ? read() : healed.cast();
    }

    /**
     * The registration of {@code key}, read without the lock: an O(1), eventually consistent current-pointer lookup
     * for readers.
     *
     * @param key the table key
     * @return the entry, empty when the table is unregistered, or an Err of kind CORRUPT for a registry (or an entry
     * for {@code key}) that does not decode, or of kind IO when it cannot be read
     */
    public Result<Optional<CatalogEntry>, ErrorDetails> lookup(final String key) {
        return read().then(map -> entry(map, key));
    }

    private Result<Optional<CatalogEntry>, ErrorDetails> entry(final Map<String, Object> map, final String key) {
        final var value = map.get(key);
        final var entry = decode(value);
        if (value != null && entry.isEmpty() && !reserved(value)) {
            return corrupt("the entry for \"" + key + "\" is not {version, pointer?}");
        }
        return Result.ok(entry);
    }

    /**
     * Whether {@code value} is the entry of a table reserved before its first version is recorded: no version, and
     * nothing but a reservation, if that.
     */
    private static boolean reserved(final Object value) {
        return value instanceof Map<?, ?> map && !map.containsKey("version")
                && map.keySet().stream().allMatch("reserved"::equals);
    }

    private <T> Result<T, ErrorDetails> corrupt(final String detail) {
        return Result.fail(Kind.CORRUPT, "Corrupt catalog registry " + registry + "; it maps every Delta/Iceberg "
                + "table registered here to its current version, so it cannot be ignored. Restore it, or delete it "
                + "to re-register those tables from scratch: " + detail);
    }

    /**
     * The registry's entries. A missing registry is a fresh one; a present but unreadable one is not, since reading
     * it as empty would hand back "unregistered" for every table it tracks and re-register each at version 0.
     */
    private Result<Map<String, Object>, ErrorDetails> read() {
        final var stat = STORAGE.stat(registry);
        if (!(stat instanceof Ok<Optional<Entry>, ErrorDetails>(var found))) {
            return stat.cast();
        }
        // Only a file is a registry: anything else is a fresh, empty one.
        if (found.isEmpty() || found.get().directory()) {
            return Result.ok(new LinkedHashMap<>());
        }
        // The registry is tiny, so an oversized file is corruption, rejected before it is read into memory.
        final var size = found.get().size();
        if (size > Limits.METADATA) {
            return corrupt("it is " + size + " bytes, exceeding the " + Limits.METADATA + "-byte cap");
        }
        final var opened = STORAGE.open(registry);
        if (!(opened instanceof Ok<Input, ErrorDetails>(var input))) {
            return opened.cast();
        }
        final byte[] bytes;
        try (input) {
            // Checked again on the open file: one swapped in after the stat would otherwise be read whole.
            if (input.length() > Limits.METADATA) {
                return corrupt("it is " + input.length() + " bytes, exceeding the " + Limits.METADATA + "-byte cap");
            }
            final var read = input.read(0, (int) input.length());
            if (!read.ok()) {
                return read.cast();
            }
            bytes = read.value();
        }
        final String text;
        try {
            text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
        } catch (final CharacterCodingException error) {
            return corrupt("it is not UTF-8");
        }
        final var parsed = JSON.parse(text);
        if (!(parsed instanceof Ok<Object, ErrorDetails>(var decoded))) {
            return corrupt(parsed.error().message());
        }
        if (!(decoded instanceof Map<?, ?> map)) {
            return corrupt("expected a JSON object");
        }
        final var entries = new LinkedHashMap<String, Object>();
        map.forEach((name, value) -> entries.put((String) name, value));
        return Result.ok(entries);
    }

    /**
     * Writes {@code map}, durable before it is visible, so a crash never leaves the registry naming versions it never
     * recorded.
     */
    private Result<Void, ErrorDetails> write(final Map<String, Object> map) {
        // The text first, and the output closed however the write ends, so nothing it throws leaves the temp file or
        // its handle.
        final var bytes = JSON.write(map).getBytes(StandardCharsets.UTF_8);
        final var created = STORAGE.create(registry);
        if (!(created instanceof Ok<Output, ErrorDetails>(var opened))) {
            return created.cast();
        }
        try (var output = opened) {
            final var written = output.write(bytes);
            if (!written.ok()) {
                output.abort();
                return written;
            }
            return output.commit();
        }
    }
}
