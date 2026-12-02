package org.libdbm.bigdata.format.iceberg;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.iceberg.internal.Backends;
import org.libdbm.bigdata.format.iceberg.internal.Metadata;
import org.libdbm.bigdata.storage.LocalCatalog;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;

import java.util.Objects;
import java.util.Optional;

/**
 * Resolves the current metadata of an Iceberg table. The reader and the writer both
 * resolve which metadata file is current through this one interface, so a catalog-backed implementation (REST, Glue,
 * Hive) keeps reads and writes on the same snapshot.
 */
@FunctionalInterface
public interface IcebergCatalog {

    /**
     * The default catalog: the highest-versioned metadata file listed in
     * {@code <root>/metadata/} ({@code v<n>} or {@code <n>-<uuid>}), on any storage, failing closed on two files of
     * one version.
     *
     * @return the catalog
     */
    static IcebergCatalog filesystem() {
        return (storage, root, oversized) -> {
            Objects.requireNonNull(storage, "storage");
            Objects.requireNonNull(root, "root");
            return Malformed.capture(() -> Metadata.current(storage, root, oversized));
        };
    }

    /**
     * A local-catalog catalog: the current metadata resolved in O(1) from the pointer
     * {@link IcebergBackend#catalog} records in {@code catalog}, keyed by the root's text, with no listing. With no
     * entry it falls back to the listing, so a table that already exists is adopted rather than restarted at version
     * 0. The registry is a local file, so a table off local storage is UNSUPPORTED ("This Iceberg backend needs a
     * local table; &lt;root&gt; is on &lt;scheme&gt; storage").
     *
     * @param catalog the registry
     * @return the catalog
     */
    static IcebergCatalog catalog(final LocalCatalog catalog) {
        return new Backends.Pointer(Objects.requireNonNull(catalog, "catalog"));
    }

    /**
     * The current metadata of the table at {@code root}.
     *
     * @param storage   where the table is
     * @param root      the table's root
     * @param oversized whether to read metadata past the 128 MiB cap, for recovery only (reading a table
     *                  whose metadata is already over the cap, so that expiring snapshots can prune it)
     * @return the metadata, or empty when the table has none yet; an Err of kind {@link Kind#LIMIT} for metadata
     * over the cap, {@link Kind#CORRUPT} for metadata that does not decode or a split-brain, or the
     * storage's failure
     */
    Result<Optional<IcebergMetadata>, ErrorDetails> current(Storage storage, Location root, boolean oversized);
}
