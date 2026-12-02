package org.libdbm.bigdata.format.iceberg.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.internal.Counters;
import org.libdbm.bigdata.core.internal.Limits;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.iceberg.IcebergMetadata;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;
import org.libdbm.bigdata.util.JSON;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.zip.GZIPInputStream;

/**
 * The capped read of an Iceberg metadata file and the fail-closed lookups in it: the current schema, the current
 * snapshot, a snapshot's schema, the format-version check, and the filesystem catalog's current metadata. Metadata is
 * untrusted JSON: a field of the wrong JSON type is CORRUPT.
 */
public final class Metadata {

    /**
     * The largest buffer one read or inflation can fill, with {@code oversized}: a Java array's bound.
     */
    private static final long MOST = Limits.ARRAY;
    /**
     * The top-level integer keys {@link #shaped} checks.
     */
    private static final List<String> INTEGERS = List.of("format-version", "last-sequence-number",
            "last-updated-ms", "last-column-id", "current-schema-id", "default-spec-id", "last-partition-id",
            "current-snapshot-id", "default-sort-order-id");
    /**
     * The top-level keys {@link #shaped} checks are lists of objects.
     */
    private static final List<String> LISTS = List.of("schemas", "partition-spec", "partition-specs", "snapshots",
            "snapshot-log", "metadata-log", "sort-orders", "statistics", "partition-statistics");
    /**
     * The integer keys of a snapshot {@link #shaped} checks.
     */
    private static final List<String> SNAPSHOT = List.of("snapshot-id", "parent-snapshot-id", "sequence-number",
            "timestamp-ms", "schema-id");

    private Metadata() {
    }

    /**
     * The current metadata of the table at {@code root}, found by listing its {@code metadata/} directory
     * ({@link Listing#latest}).
     *
     * @param storage   where the table is
     * @param root      the table's root
     * @param oversized whether to read past {@link Limits#METADATA}, for recovery only
     * @return the metadata, or empty when the table has none yet
     * @throws Malformed as {@link Listing#latest} and {@link #read} fail
     */
    public static Optional<IcebergMetadata> current(final Storage storage, final Location root,
                                                    final boolean oversized) {
        final var latest = Listing.latest(storage, Malformed.unwrap(root.child("metadata")));
        return latest.map(found -> new IcebergMetadata(found.version(), Paths.reference(found.location()),
                confined(storage, root, found.location(), oversized)));
    }

    /**
     * The current metadata of the table at {@code root} as {@link #current(Storage, Location, boolean)} finds it,
     * the newest file still listed but read only when {@code cache} does not hold it at the size, modification time
     * and version tag the listing gives. A file read is counted
     * ({@link Counters#metadata()}).
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param cache   the engine's cache
     * @return the metadata, or empty when the table has none yet
     * @throws Malformed as {@link Listing#latest} and {@link #read} fail
     */
    public static Optional<IcebergMetadata> current(final Storage storage, final Location root, final Cache cache) {
        final var latest = Listing.latest(storage, Malformed.unwrap(root.child("metadata")));
        return latest.map(found -> new IcebergMetadata(found.version(), Paths.reference(found.location()),
                cache.metadata(found.location(), found.size(), found.modified(), found.tag(), () -> {
                    Counters.metadata();
                    return confined(storage, root, found.location(), false);
                })));
    }

    /**
     * The metadata file at {@code location}, confined to the table through any symlink before it is read;
     * read as named, for its messages. The listing's and the registry's read
     * ({@link Backends.Pointer}).
     *
     * @param storage   where the table is
     * @param root      the table's root
     * @param location  the metadata file
     * @param oversized whether to read past {@link Limits#METADATA}, for recovery only
     * @return the JSON object
     * @throws Malformed DENIED for a file linked out of the table, or as {@link #read} fails
     */
    static Map<String, Object> confined(final Storage storage, final Location root, final Location location,
                                        final boolean oversized) {
        Malformed.unwrap(storage.confine(root, location));
        return read(storage, location, oversized);
    }

    /**
     * The metadata JSON object in the file at {@code location}, its integers exact. The file is rejected over
     * {@link Limits#METADATA} before it is read; a gzip-compressed one (found by its magic bytes) is inflated under
     * the same cap.
     *
     * @param storage   where the file is
     * @param location  the metadata file
     * @param oversized whether to lift the cap, for recovery only (reading a table whose metadata is already over
     *                  it, so that expiring snapshots can prune it)
     * @return the JSON object
     * @throws Malformed LIMIT over the cap, before or after inflation; CORRUPT for gzip, UTF-8 or JSON that does not
     *                   decode, or JSON that is not an object; or the storage's failure
     */
    public static Map<String, Object> read(final Storage storage, final Location location, final boolean oversized) {
        final var cap = oversized ? MOST : Limits.METADATA;
        final var input = Malformed.unwrap(storage.open(location));
        byte[] bytes;
        try (input) {
            if (input.length() > cap) {
                throw limit("Iceberg metadata " + location + " is " + input.length() + " bytes, over the "
                        + cap + "-byte cap (expire old snapshots)");
            }
            bytes = Malformed.unwrap(input.read(0, (int) input.length()));
        }
        if (bytes.length > 1 && (bytes[0] & 0xff) == 0x1f && (bytes[1] & 0xff) == 0x8b) {
            bytes = inflate(bytes, cap, location);
        }
        final String text;
        try {
            text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (final CharacterCodingException error) {
            throw Malformed.corrupt("Malformed UTF-8 in Iceberg metadata " + location);
        }
        final var decoded = Malformed.unwrap(JSON.parse(text, true));
        if (!(decoded instanceof Map<?, ?> map)) {
            throw Malformed.corrupt("Iceberg metadata " + location + " is not a JSON object");
        }
        @SuppressWarnings("unchecked") final var json = (Map<String, Object>) map;
        shaped(json, "Iceberg metadata " + location);
        return json;
    }

    /**
     * Checks the top-level keys of table {@code metadata} against the types the Iceberg table spec gives them, so a
     * key of the wrong type is CORRUPT naming it. An absent key is left to the code that
     * needs it.
     */
    private static void shaped(final Map<String, Object> metadata, final String where) {
        INTEGERS.forEach(key -> want(metadata, key, Long.class, where));
        for (final var key : List.of("table-uuid", "location")) {
            want(metadata, key, String.class, where);
        }
        want(metadata, "schema", Map.class, where);
        for (final var key : LISTS) {
            if (metadata.get(key) != null) {
                list(metadata, key, where);
            }
        }
        final var schemas = new ArrayList<Map<String, Object>>();
        if (metadata.get("schema") instanceof Map<?, ?> schema) {
            schemas.add(cast(schema));
        }
        if (metadata.get("schemas") != null) {
            schemas.addAll(list(metadata, "schemas", where));
        }
        for (final var schema : schemas) {
            final var within = "the table schema in " + where;
            want(schema, "schema-id", Long.class, within);
            for (final var field : list(schema, "fields", within)) {
                need(field, "id", Long.class, within);
                need(field, "name", String.class, within);
                want(field, "required", Boolean.class, within);
                if (field.get("type") == null) {
                    need(field, "type", String.class, within);
                }
            }
        }
        if (metadata.get("snapshots") != null) {
            for (final var snapshot : list(metadata, "snapshots", where)) {
                SNAPSHOT.forEach(key -> want(snapshot, key, Long.class, where));
                want(snapshot, "manifest-list", String.class, where);
                want(snapshot, "summary", Map.class, where);
            }
        }
        if (metadata.get("partition-specs") != null) {
            for (final var spec : list(metadata, "partition-specs", where)) {
                need(spec, "spec-id", Long.class, where);
                for (final var field : list(spec, "fields", where)) {
                    want(field, "source-id", Long.class, where);
                    want(field, "field-id", Long.class, where);
                    want(field, "name", String.class, where);
                    want(field, "transform", String.class, where);
                }
            }
        }
        if (want(metadata, "properties", Map.class, where) instanceof Map<?, ?> properties) {
            properties.forEach((key, value) -> {
                if (!(value instanceof String)) {
                    throw Malformed.corrupt("Malformed Iceberg metadata: property \"" + key + "\" is not text in "
                            + where);
                }
            });
        }
        if (want(metadata, "refs", Map.class, where) instanceof Map<?, ?> refs) {
            refs.forEach((key, value) -> {
                if (!(value instanceof Map)) {
                    throw Malformed.corrupt("Malformed Iceberg metadata: ref \"" + key + "\" is not an object in "
                            + where);
                }
            });
        }
    }

    /**
     * {@code json}'s {@code key} as a {@code type}: one absent or of another type is CORRUPT naming the key.
     */
    private static Object need(final Map<String, Object> json, final String key, final Class<?> type,
                               final String where) {
        final var value = json.get(key);
        if (type.isInstance(value)) {
            return value;
        }
        throw Malformed.corrupt("Malformed Iceberg metadata: \"" + key + "\" is "
                + (value == null ? "absent" : "not " + kind(type)) + " in " + where);
    }

    /**
     * {@code json}'s {@code key} as a {@code type}, or null when it is absent, as {@link #need}.
     */
    private static Object want(final Map<String, Object> json, final String key, final Class<?> type,
                               final String where) {
        return json.get(key) == null ? null : need(json, key, type, where);
    }

    /**
     * {@code json}'s {@code key}, a list of objects, as {@link #need}.
     */
    private static List<Map<String, Object>> list(final Map<String, Object> json, final String key,
                                                  final String where) {
        final var items = (List<?>) need(json, key, List.class, where);
        final var objects = new ArrayList<Map<String, Object>>(items.size());
        for (final var item : items) {
            if (!(item instanceof Map<?, ?> map)) {
                throw Malformed.corrupt("Malformed Iceberg metadata: \"" + key + "\" holds " + JSON.write(item)
                        + ", not an object, in " + where);
            }
            objects.add(cast(map));
        }
        return objects;
    }

    /**
     * The JSON kind {@code type} reads as, for a message.
     */
    private static String kind(final Class<?> type) {
        if (type == Long.class) {
            return "an integer";
        }
        if (type == String.class) {
            return "text";
        }
        if (type == Boolean.class) {
            return "a boolean";
        }
        return type == List.class ? "a list" : "an object";
    }

    /**
     * The gzip stream {@code bytes} inflated, LIMIT past {@code cap} bytes.
     */
    private static byte[] inflate(final byte[] bytes, final long cap, final Location location) {
        final var out = new ByteArrayOutputStream();
        try (var gzip = new GZIPInputStream(new ByteArrayInputStream(bytes))) {
            final var buffer = new byte[64 * 1024];
            var total = 0L;
            for (var count = gzip.read(buffer); count >= 0; count = gzip.read(buffer)) {
                total += count;
                if (total > cap) {
                    throw limit("Iceberg metadata " + location + " inflates past the " + cap
                            + "-byte cap (expire old snapshots)");
                }
                out.write(buffer, 0, count);
            }
        } catch (final IOException error) {
            throw Malformed.corrupt("Iceberg metadata " + location + " is not valid gzip: " + error.getMessage());
        }
        return out.toByteArray();
    }

    private static Malformed limit(final String message) {
        return new Malformed(new ErrorDetails(Kind.LIMIT, message));
    }

    /**
     * The {@code format-version} of {@code json} (1 when absent), checked readable: versions 1, 2
     * and 3 are read.
     *
     * @param json  the metadata
     * @param table the table, for the message
     * @return the version
     * @throws Malformed UNSUPPORTED for any other version
     */
    public static int format(final Map<String, Object> json, final String table) {
        final var format = json.getOrDefault("format-version", 1L);
        if (format instanceof Long version && version >= 1 && version <= 3) {
            return version.intValue();
        }
        throw Malformed.unsupported("Iceberg format-version " + format + " is not supported (1, 2 and 3 are) in "
                + table);
    }

    /**
     * The current schema of {@code json}, for the reader and the writer alike. A
     * present but dangling {@code current-schema-id} is corrupt metadata (reading under the wrong schema mistypes
     * every column), so it fails closed; only an absent id falls back to the first schema, and a version 1 table
     * with no {@code schemas} to its single {@code schema}.
     *
     * @param json  the metadata
     * @param table the table, for the message
     * @return the schema object
     * @throws Malformed CORRUPT for a dangling id, a malformed {@code schemas} list, or no schema at all
     */
    public static Map<String, Object> schema(final Map<String, Object> json, final String table) {
        final var schemas = objects(json, "schemas", table);
        if (!schemas.isEmpty()) {
            final var id = json.get("current-schema-id");
            if (id == null) {
                return schemas.getFirst();
            }
            if (!(id instanceof Long)) {
                throw malformed("current-schema-id", table);
            }
            return schemas.stream().filter(schema -> id.equals(schema.get("schema-id"))).findFirst()
                    .orElseThrow(() -> Malformed.corrupt("Iceberg metadata references current-schema-id " + id
                            + " but no schema has that id (corrupt metadata) in " + table));
        }
        if (!(json.get("schema") instanceof Map<?, ?> schema)) {
            throw Malformed.corrupt("Iceberg metadata has no schema (corrupt metadata) in " + table);
        }
        return cast(schema);
    }

    /**
     * The schema {@code snapshot} was written under, bound by its own {@code schema-id} so a time-traveled snapshot
     * decodes under its own schema. A snapshot with no {@code schema-id} (older
     * metadata), or no snapshot, takes the current schema ({@link #schema(Map, String)}).
     *
     * @param json     the metadata
     * @param snapshot the snapshot, or null for a table with none
     * @param table    the table, for the message
     * @return the schema object
     * @throws Malformed CORRUPT for a {@code schema-id} no schema declares, or as {@link #schema(Map, String)}
     */
    public static Map<String, Object> schema(final Map<String, Object> json, final Map<String, Object> snapshot,
                                             final String table) {
        final var id = snapshot == null ? null : snapshot.get("schema-id");
        if (id == null) {
            return schema(json, table);
        }
        return objects(json, "schemas", table).stream().filter(schema -> id.equals(schema.get("schema-id")))
                .findFirst().orElseThrow(() -> Malformed.corrupt("Iceberg snapshot references schema-id " + id
                        + " but no schema declares it"));
    }

    /**
     * The current snapshot of {@code json}, for the reader and the writer alike. A
     * present but dangling {@code current-snapshot-id} is corrupt metadata (the reader would serve unrelated data,
     * the writer carry the wrong manifests forward), so it fails closed; only an absent or -1 pointer falls back to
     * the last snapshot.
     *
     * @param json  the metadata
     * @param table the table, for the message
     * @return the snapshot, or empty when the table has none
     * @throws Malformed CORRUPT for a dangling id or a malformed {@code snapshots} list
     */
    public static Optional<Map<String, Object>> snapshot(final Map<String, Object> json, final String table) {
        final var snapshots = objects(json, "snapshots", table);
        if (snapshots.isEmpty()) {
            return Optional.empty();
        }
        final var current = json.get("current-snapshot-id");
        if (current == null || Objects.equals(current, -1L)) {
            return Optional.of(snapshots.getLast());
        }
        return Optional.of(snapshots.stream().filter(snapshot -> current.equals(snapshot.get("snapshot-id")))
                .findFirst().orElseThrow(() -> Malformed.corrupt("Iceberg metadata references current-snapshot-id "
                        + current + " but no snapshot has that id (corrupt metadata) in " + table)));
    }

    /**
     * The JSON objects of the list {@code key} names in {@code json}, empty when it is absent.
     *
     * @param json  a JSON object
     * @param key   the list's key
     * @param table the table, for the message
     * @return the objects
     * @throws Malformed CORRUPT when the value is not a list of objects
     */
    public static List<Map<String, Object>> objects(final Map<String, Object> json, final String key,
                                                    final String table) {
        final var value = json.get(key);
        if (value == null) {
            return List.of();
        }
        if (!(value instanceof List<?> list)) {
            throw malformed(key, table);
        }
        final var objects = new ArrayList<Map<String, Object>>(list.size());
        for (final var item : list) {
            if (!(item instanceof Map<?, ?> map)) {
                throw malformed(key, table);
            }
            objects.add(cast(map));
        }
        return objects;
    }

    /**
     * The CORRUPT failure for a metadata field of the wrong JSON type.
     *
     * @param key   the field
     * @param table the table, for the message
     * @return the failure, to throw
     */
    public static Malformed malformed(final String key, final String table) {
        return Malformed.corrupt("Iceberg metadata field \"" + key + "\" is malformed (corrupt metadata) in "
                + table);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cast(final Map<?, ?> map) {
        return (Map<String, Object>) map;
    }

    /**
     * {@code value} with every JSON object and list in it copied unmodifiable, key order and nulls kept.
     *
     * @param value a JSON value as {@link JSON#parse} reads it
     * @return the unmodifiable copy
     */
    public static Object freeze(final Object value) {
        return switch (value) {
            case Map<?, ?> map -> {
                final var copy = new LinkedHashMap<Object, Object>();
                map.forEach((key, item) -> copy.put(key, freeze(item)));
                yield Collections.unmodifiableMap(copy);
            }
            case List<?> list -> {
                final var copy = new ArrayList<>(list.size());
                list.forEach(item -> copy.add(freeze(item)));
                yield Collections.unmodifiableList(copy);
            }
            case null, default -> value;
        };
    }
}
