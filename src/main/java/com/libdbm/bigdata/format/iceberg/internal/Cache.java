package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Memo;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.storage.Location;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/**
 * Parsed Iceberg metadata files and decoded manifests, kept by location for the queries of one SQL engine, reached
 * through the engine's {@code scan.Caches}. Both are immutable once
 * published (a new metadata version is a new file; a manifest is never rewritten), so an entry never goes stale. A
 * metadata file is keyed by its size, modification time and version tag too, at the storage's own precision, since a
 * table recreated at the same path writes its first metadata file under the same name: S3's times are whole seconds,
 * so a table recreated within one is told apart by its {@code ETag} alone; a manifest is keyed by the length its
 * manifest list records. The least recently used entries go first once more than the capacity is held: a manifest
 * charged its decoded entries' bytes ({@link Plan.DataFile#memory}), and a metadata file the larger
 * of its source bytes and an estimate of its parsed tree ({@code estimate}), so the capacity bounds what is held. An
 * entry larger than the capacity is returned but not kept. Safe for concurrent use, through the shared kernel
 * {@link Memo}: two queries missing one entry at once read it once, the second waiting for the first's read.
 */
public final class Cache {

    /**
     * The default capacity, 64 MiB.
     */
    public static final long CAPACITY = 64L << 20;

    /**
     * The parsed metadata and decoded manifests, by their keys.
     */
    private final Memo<Object, Object> memo;

    /**
     * A cache of the default capacity.
     */
    public Cache() {
        this(CAPACITY);
    }

    /**
     * A cache holding at most {@code capacity} bytes.
     *
     * @param capacity the most bytes held
     */
    public Cache(final long capacity) {
        this.memo = new Memo<>(capacity);
    }

    /**
     * An estimate of the heap a parsed JSON tree holds: 64 bytes a map and 48 an entry, 56 a list and 8 an element,
     * 48 bytes and one a character for a string, 24 for a number or a boolean, and its parts.
     *
     * @param value the tree, of maps, lists, strings, numbers, booleans and nulls
     * @return the bytes
     */
    static long estimate(final Object value) {
        return switch (value) {
            case null -> 0;
            case String text -> 48L + text.length();
            case Map<?, ?> map -> {
                var bytes = 64L;
                for (final var entry : map.entrySet()) {
                    bytes += 48 + estimate(entry.getKey()) + estimate(entry.getValue());
                }
                yield bytes;
            }
            case List<?> list -> {
                var bytes = 56L;
                for (final var element : list) {
                    bytes += 8 + estimate(element);
                }
                yield bytes;
            }
            default -> 24;
        };
    }

    /**
     * The metadata JSON published at {@code location}, {@code size} bytes long, last modified at {@code modified} and
     * at version {@code tag}, as {@code read} parses it when it is not held.
     *
     * @param location the metadata file
     * @param size     its size, as its storage gives it
     * @param modified its modification time, as its storage gives it
     * @param tag      its version tag, as its storage gives it; empty for a storage with none
     * @param read     parses the file
     * @return the metadata JSON
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> metadata(final Location location, final long size, final Instant modified,
                                        final String tag, final Supplier<Map<String, Object>> read) {
        return (Map<String, Object>) remember(new Metadata(location, size, modified, tag), read,
                value -> Math.max(size, estimate(value)));
    }

    /**
     * The entries of the manifest at {@code location}, {@code length} bytes long as its manifest list records, as
     * {@code read} decodes them when they are not held.
     *
     * @param location the manifest
     * @param length   its length
     * @param read     decodes its entries
     * @return the entries
     */
    @SuppressWarnings("unchecked")
    public List<Entry> manifest(final Location location, final long length, final Supplier<List<Entry>> read) {
        return (List<Entry>) remember(new Manifest(location, length), read, value -> ((List<Entry>) value).stream()
                .mapToLong(entry -> entry.file().memory()).sum());
    }

    private Object remember(final Object key, final Supplier<?> read, final ToLongFunction<Object> charge) {
        return memo.get(key, () -> Result.ok(read.get()), charge).value();
    }

    private record Metadata(Location location, long size, Instant modified, String tag) {
    }

    private record Manifest(Location location, long length) {
    }
}
