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
     * Records {@code key}'s new current {@code version} and optional metadata {@code pointer}, written when the
     * transaction's body returns Ok.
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
