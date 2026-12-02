package org.libdbm.bigdata.format.iceberg;

import org.libdbm.bigdata.format.iceberg.internal.Metadata;

import java.util.Map;
import java.util.Objects;

/**
 * A table's current metadata as a catalog resolves it. The version and the file are held beside the JSON object, not
 * as synthetic keys in it, so they can never leak into a published file.
 *
 * @param version the metadata file's version
 * @param file    the absolute URI the metadata was read from
 * @param json    the metadata file's JSON object, its integers exact (64-bit snapshot ids stay exact), unmodifiable at
 *                every level
 */
public record IcebergMetadata(long version, String file, Map<String, Object> json) {

    /**
     * The metadata, with {@code json} copied unmodifiable at every level.
     *
     * @param version the metadata file's version
     * @param file    the absolute URI the metadata was read from
     * @param json    the metadata file's JSON object
     */
    @SuppressWarnings("unchecked")
    public IcebergMetadata {
        Objects.requireNonNull(file, "file");
        json = (Map<String, Object>) Metadata.freeze(Objects.requireNonNull(json, "json"));
    }
}
