package com.libdbm.bigdata.storage;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * The view of a {@link LocalCatalog}'s registry inside {@link LocalCatalog#guarded}. One transaction is for one
 * thread.
 */
public final class CatalogTransaction {

    private final Map<String, Object> map;
    private boolean dirty;

    CatalogTransaction(final Map<String, Object> map) {
        this.map = map;
    }

    /**
     * The registration of {@code key}.
     *
     * @param key the table key
     * @return the entry, or empty when the table is unregistered (or, for a key other than the transaction's own,
     * recorded in a form this library does not read)
     */
    public Optional<CatalogEntry> entry(final String key) {
        return LocalCatalog.decode(map.get(key));
    }

    /**
     * A transaction's reservation of a table: a commit through the registry to the table waits until it is cleared.
     *
     * @param id      the transaction holding it
     * @param version the version it reserved
     */
    public record Reservation(String id, long version) {
    }

    /**
     * Records {@code key}'s new current {@code version} and optional metadata {@code pointer}, clearing its
     * reservation, written when the transaction's body returns Ok.
     *
     * @param key     the table key
     * @param version the new current version
     * @param pointer the new current metadata file; null for none
     */
    public void put(final String key, final long version, final String pointer) {
        final var value = new LinkedHashMap<String, Object>();
        value.put("version", version);
        if (pointer != null) {
            value.put("pointer", pointer);
        }
        map.put(key, value);
        dirty = true;
    }

    /**
     * {@code key}'s recorded current version.
     *
     * @param key the table key
     * @return the version, or empty when none is recorded
     */
    public Optional<Long> version(final String key) {
        return map.get(key) instanceof Map<?, ?> entry && entry.get("version") instanceof Long version
                ? Optional.of(version) : Optional.empty();
    }

    /**
     * The transaction holding {@code key}'s reservation, and the version it reserved.
     *
     * @param key the table key
     * @return the reservation, or empty when none is held
     */
    public Optional<Reservation> reservation(final String key) {
        if (map.get(key) instanceof Map<?, ?> entry && entry.get("reserved") instanceof Map<?, ?> reserved
                && reserved.get("id") instanceof String id && reserved.get("version") instanceof Long version) {
            return Optional.of(new Reservation(id, version));
        }
        return Optional.empty();
    }

    /**
     * Reserves {@code version} of {@code key} for transaction {@code id}, keeping its recorded version: a commit
     * through the registry to {@code key} waits until the reservation is cleared.
     *
     * @param key     the table key
     * @param id      the transaction
     * @param version the version it will commit
     */
    public void reserve(final String key, final String id, final long version) {
        final var value = copy(key);
        final var reserved = new LinkedHashMap<String, Object>();
        reserved.put("id", id);
        reserved.put("version", version);
        value.put("reserved", reserved);
        map.put(key, value);
        dirty = true;
    }

    /**
     * Clears {@code key}'s reservation, keeping its recorded version.
     *
     * @param key the table key
     */
    public void unreserve(final String key) {
        if (map.get(key) instanceof Map<?, ?>) {
            final var value = copy(key);
            value.remove("reserved");
            map.put(key, value);
            dirty = true;
        }
    }

    private LinkedHashMap<String, Object> copy(final String key) {
        final var value = new LinkedHashMap<String, Object>();
        if (map.get(key) instanceof Map<?, ?> entry) {
            entry.forEach((name, field) -> value.put((String) name, field));
        }
        return value;
    }

    boolean dirty() {
        return dirty;
    }

    /**
     * The registry value of {@code key} as it will be written.
     */
    Object raw(final String key) {
        return map.get(key);
    }
}
