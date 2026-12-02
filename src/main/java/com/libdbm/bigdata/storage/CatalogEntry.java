package com.libdbm.bigdata.storage;

import java.util.Optional;

/**
 * A table's registration in a {@link LocalCatalog}.
 *
 * @param version the table's current version
 * @param pointer the table's current metadata file, when the format records one (Iceberg)
 */
public record CatalogEntry(long version, Optional<String> pointer) {
}
