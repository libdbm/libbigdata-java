package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.IcebergMetadata;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.scan.internal.Rows;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Staging;
import com.libdbm.bigdata.util.JSON;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * The commit side of the Iceberg writer: the metadata a commit builds, its metadata log and name mapping, the
 * publish and the cleanup of a failed write, with the current read through the options' backend. Failures throw a
 * {@link Malformed}.
 *
 * @param storage where the table is
 * @param root    the table's root, absolute
 * @param options the writer's options
 */
public record Commits(Storage storage, Location root, IcebergOptions options) {

    /**
     * The metadata-log entries a commit keeps when the table does not say: Iceberg's default.
     */
    private static final int HISTORY = 100;

    /**
     * {@code table} with its INT8 and INT16 columns widened to INT32. Iceberg's smallest
     * integer is {@code int}, so the schema declares them so, and data files left narrow would fail the read's column
     * check.
     *
     * @param table the rows
     * @return the rows, widened
     * @throws Malformed a cast's failure
     */
    public static Table widen(final Table table) {
        final var fields = table.schema().fields();
        if (fields.stream().noneMatch(field -> narrow(field.type()))) {
            return table;
        }
        final var widened = new ArrayList<Field>(fields.size());
        final var columns = new ArrayList<Column>(fields.size());
        for (var i = 0; i < fields.size(); i++) {
            final var field = fields.get(i);
            final var column = table.column(i);
            widened.add(narrow(field.type()) ? field.withType(DataType.INT32) : field);
            columns.add(narrow(column.type()) ? Malformed.unwrap(column.cast(DataType.INT32)) : column);
        }
        return Malformed.unwrap(Table.of(table.name(), columns, new Schema(widened, table.schema().metadata()),
                table.metadata()));
    }

    private static boolean narrow(final DataType type) {
        return type == DataType.INT8 || type == DataType.INT16;
    }

    /**
     * Refuses a write to the table {@code json} describes unless it is format version 2: version 3 is read
     * only, and a version 1 table is not republished as version 2.
     *
     * @param json  the current metadata
     * @param table the table, for the message
     * @throws Malformed UNSUPPORTED for another version, or as {@link Metadata#format} fails
     */
    public static void writable(final Map<String, Object> json, final String table) {
        final var version = Metadata.format(json, table);
        if (version != 2) {
            throw Malformed.unsupported("Iceberg format-version " + version + " is not written (only 2 is) in "
                    + table);
        }
    }

    /**
     * The dotted paths of the places the schema object {@code committed} declares required, at any depth, as
     * {@link #required(Map, Table)} names them: a field, a struct's child, a list's {@code element} and a map's
     * {@code value}. A streamed write compares them at the commit with those it checked its rows against.
     *
     * @param committed a schema object
     * @return the paths, depth first
     * @throws Malformed CORRUPT as {@link Schemas#parse} fails
     */
    public static List<String> required(final Map<String, Object> committed) {
        final var paths = new ArrayList<String>();
        for (final var field : Schemas.parse(committed).fields()) {
            required(field, field.name(), paths);
        }
        return paths;
    }

    private static void required(final Field field, final String path, final List<String> paths) {
        if (!field.nullable()) {
            paths.add(path);
        }
        switch (field.type()) {
            case STRUCT -> field.children().forEach(child -> required(child, path + "." + child.name(), paths));
            case LIST -> required(field.children().getFirst(), path + ".element", paths);
            case MAP -> required(field.children().getFirst().children().get(1), path + ".value", paths);
            default -> {
            }
        }
    }

    /**
     * {@code summary} with the snapshot's totals, summed from its manifest list {@code manifests}, so a reader's
     * planner knows its rows without opening a manifest: {@code total-records} (the rows of the data
     * manifests' added and existing files) and {@code total-data-files}. Left out when a data manifest does not record
     * its counts, and when a delete manifest holds a live entry: its deletes, which may overlap, make the data files'
     * rows overstate the live ones, as {@code count()} refuses to count them.
     *
     * @param summary   the summary, {@code operation} first
     * @param manifests the snapshot's manifest list
     * @return the summary with its totals
     */
    public static Map<String, String> totals(final Map<String, String> summary, final List<Plan.Manifest> manifests) {
        var records = 0L;
        var files = 0L;
        for (final var manifest : manifests) {
            if (manifest.content() != Plan.DATA) {
                if (manifest.added() == null || manifest.existing() == null
                        || manifest.added() + (long) manifest.existing() > 0) {
                    return summary;
                }
                continue;
            }
            if (manifest.rows() == null || manifest.kept() == null || manifest.added() == null
                    || manifest.existing() == null) {
                return summary;
            }
            records += manifest.rows() + manifest.kept();
            files += manifest.added() + (long) manifest.existing();
        }
        final var out = new LinkedHashMap<>(summary);
        out.put("total-records", String.valueOf(records));
        out.put("total-data-files", String.valueOf(files));
        return out;
    }

    /**
     * The {@code metadata-log} a commit on top of {@code previous} publishes: the
     * prior log and the file {@code previous} was read from, keeping the newest
     * {@code write.metadata.previous-versions-max} entries (100 by default, as Iceberg's), so the log does not grow
     * the metadata file with every commit.
     *
     * @param previous the metadata the commit builds on
     * @return the log
     */
    public static List<Object> log(final IcebergMetadata previous) {
        final var json = previous.json();
        final var log = new ArrayList<Object>();
        if (json.get("metadata-log") instanceof List<?> prior) {
            log.addAll(prior);
        }
        final var entry = new LinkedHashMap<String, Object>();
        entry.put("timestamp-ms", json.get("last-updated-ms"));
        entry.put("metadata-file", previous.file());
        log.add(entry);
        Integer limit = null;
        if (json.get("properties") instanceof Map<?, ?> properties
                && properties.get("write.metadata.previous-versions-max") != null) {
            try {
                limit = Integer.parseInt(String.valueOf(properties.get("write.metadata.previous-versions-max")));
            } catch (final NumberFormatException ignored) {
                // An unreadable value takes the default.
            }
        }
        final var keep = Math.clamp(limit == null ? HISTORY : limit, 0, log.size());
        return new ArrayList<>(log.subList(log.size() - keep, log.size()));
    }

    /**
     * The {@code schema.name-mapping.default} of a schema object, a tree of
     * (field id, names, fields) recursing into structs, list elements and map keys and values, so another engine can
     * resolve every nested id in a data file that carries none.
     *
     * @param schema the schema object
     * @return the mapping
     */
    public static List<Object> mapping(final Map<String, Object> schema) {
        return fields(schema.get("fields"));
    }

    /**
     * The name mapping {@code existing} with {@code current} (the mapping of the current schema) merged in,
     * as Iceberg Java's {@code MappingUtil.update} does. An id keeps every name it had and
     * gains its current one, a new id is added, an id the schema dropped keeps its entry for the files written under
     * it, and a current name another id also had is taken from that id, so no name maps to two fields. An entry left
     * with no name and no nested field is dropped.
     *
     * @param existing the mapping the table had, as decoded JSON
     * @param current  the current schema's mapping, from {@link #mapping}
     * @return the merged mapping
     */
    public static List<Object> merge(final List<?> existing, final List<?> current) {
        final var out = new ArrayList<Object>();
        final var ids = new LinkedHashMap<Long, Map<String, Object>>();
        for (final var entry : existing) {
            if (entry instanceof Map<?, ?> map && number(map.get("field-id")) != null) {
                final var copy = new LinkedHashMap<String, Object>();
                map.forEach((key, value) -> copy.put((String) key, value));
                ids.put(number(map.get("field-id")), copy);
                out.add(copy);
            } else {
                out.add(entry);
            }
        }
        final var owners = new LinkedHashMap<String, Long>();
        for (final var item : current) {
            final var entry = object(item);
            final var id = number(entry.get("field-id"));
            final var given = names(entry.get("names"));
            for (final var name : given) {
                owners.put(name, id);
            }
            final var old = ids.get(id);
            if (old == null) {
                out.add(entry);
                continue;
            }
            final var names = new ArrayList<>(names(old.get("names")));
            for (final var name : given) {
                if (!names.contains(name)) {
                    names.add(name);
                }
            }
            old.put("names", names);
            if (entry.get("fields") instanceof List<?> nested) {
                old.put("fields", merge(old.get("fields") instanceof List<?> prior ? prior : List.of(), nested));
            }
        }
        final var merged = new ArrayList<Object>();
        for (final var entry : out) {
            if (!(entry instanceof Map<?, ?>)) {
                merged.add(entry);
                continue;
            }
            final var map = object(entry);
            final var id = number(map.get("field-id"));
            final var kept = names(map.get("names")).stream()
                    .filter(name -> owners.get(name) == null || owners.get(name).equals(id)).toList();
            map.put("names", kept);
            if (!kept.isEmpty() || map.get("fields") instanceof List<?> fields && !fields.isEmpty()) {
                merged.add(map);
            }
        }
        return merged;
    }

    /**
     * The names of a mapping entry, none when absent.
     */
    private static List<String> names(final Object value) {
        return value instanceof List<?> list ? list.stream().map(String.class::cast).toList() : List.of();
    }

    private static List<Object> fields(final Object fields) {
        final var mapped = new ArrayList<Object>();
        for (final var item : (List<?>) fields) {
            final var field = object(item);
            mapped.add(entry(field.get("id"), (String) field.get("name"), field.get("type")));
        }
        return mapped;
    }

    private static Map<String, Object> entry(final Object id, final String name, final Object type) {
        final var entry = new LinkedHashMap<String, Object>();
        entry.put("field-id", id);
        entry.put("names", List.of(name));
        final var nested = nested(type);
        if (!nested.isEmpty()) {
            entry.put("fields", nested);
        }
        return entry;
    }

    private static List<Object> nested(final Object type) {
        if (!(type instanceof Map<?, ?> map)) {
            return List.of();
        }
        return switch (String.valueOf(map.get("type"))) {
            case "struct" -> fields(map.get("fields"));
            case "list" -> List.of(entry(map.get("element-id"), "element", map.get("element")));
            case "map" -> List.of(entry(map.get("key-id"), "key", map.get("key")),
                    entry(map.get("value-id"), "value", map.get("value")));
            default -> List.of();
        };
    }

    /**
     * A whole number of {@code json}, {@code absent} when it is missing.
     *
     * @param json   a JSON object
     * @param key    the number's key
     * @param absent the value when it is missing
     * @param table  the table, for the message
     * @return the number
     * @throws Malformed CORRUPT when it is not a whole number
     */
    public static long whole(final Map<String, Object> json, final String key, final long absent,
            final String table) {
        final var value = json.get(key);
        if (value == null) {
            return absent;
        }
        final var number = number(value);
        if (number == null) {
            throw Metadata.malformed(key, table);
        }
        return number;
    }

    /**
     * An integer as a {@code Long}, or null when it is none: built maps hold {@code Integer}s, parsed ones Longs.
     */
    private static Long number(final Object value) {
        return switch (value) {
            case Long number -> number;
            case Integer number -> number.longValue();
            case null, default -> null;
        };
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(final Object value) {
        return (Map<String, Object>) value;
    }

    /**
     * The table's current metadata, read through the options' backend, not past the read cap.
     *
     * @return the metadata, or empty for a new table
     * @throws Malformed the catalog's failure
     */
    public Optional<IcebergMetadata> head() {
        return Malformed.unwrap(Backends.of(options, storage).current(storage, root, false));
    }

    /**
     * Runs {@code write}, the staging and the commit of one write, removing the {@code staged} files when it fails
     * definitely: before the commit returned, or with an outcome other than INDETERMINATE (a commit that may have
     * landed may reference them, so they are kept).
     *
     * @param staged the files the write stages, recorded as it writes them
     * @param write  the write, returning the commit's outcome
     * @return the outcome, or the failure: IO, caused by it, when a staged file could not be removed
     */
    public Result<Long, ErrorDetails> run(final List<Location> staged,
            final Supplier<Result<Long, ErrorDetails>> write) {
        final Result<Result<Long, ErrorDetails>, ErrorDetails> outcome;
        try {
            outcome = Malformed.capture(write);
        } catch (final RuntimeException error) {
            Staging.discard(storage, staged);
            throw error;
        }
        final var result = outcome instanceof Ok<Result<Long, ErrorDetails>, ErrorDetails>(var committed) ? committed
                : outcome.<Long>cast();
        if (result instanceof Err<Long, ErrorDetails>(var error) && error.kind() != Kind.INDETERMINATE) {
            return cleanup(error, staged);
        }
        if (result.ok() && options.backend() instanceof Stager stager) {
            stager.settled(staged);
        }
        return result;
    }

    /**
     * Removes the {@code staged} files of a write that failed with {@code cause}. Unlike
     * Delta's best-effort cleanup, a file that cannot be removed is reported, so a half-cleaned commit is observable.
     *
     * @param cause  the write's failure
     * @param staged the files it staged
     * @return {@code cause}, or IO caused by it when a file could not be removed
     */
    public Result<Long, ErrorDetails> cleanup(final ErrorDetails cause, final List<Location> staged) {
        final var failed = Staging.discard(storage, staged);
        if (failed.isEmpty()) {
            return Result.err(cause);
        }
        return Result.err(new ErrorDetails(Kind.IO, "Iceberg commit failed (" + cause.kind() + ": "
                + cause.message() + "); additionally, cleanup could not remove staged files: "
                + String.join("; ", failed), cause));
    }

    /**
     * Refuses {@code table}, rows appended under the table schema {@code committed}, when it holds a NULL where that
     * schema declares a field required, at any depth: an append compares structure, the rows deciding
     * nullability.
     *
     * @param committed the table's current schema object
     * @param table     the rows
     * @throws Malformed INVALID "Iceberg NOT NULL constraint violated on &lt;root&gt;: N row(s) hold a null in required
     *                   column "&lt;path&gt;": no data was committed"; CORRUPT as {@link Schemas#parse} fails
     */
    public void required(final Map<String, Object> committed, final Table table) {
        Rows.nulls("Iceberg", root.toString(), Schemas.parse(committed).fields(), table, "required");
    }

    /**
     * The JSON text of {@code metadata}, refused over the options' {@code ceiling} before it is published. The
     * reader refuses metadata over its cap, so an unchecked publish could make a current
     * metadata file that neither the next read nor an expiry can open. The size is the UTF-8 length, as the read
     * checks the file's.
     *
     * @param metadata the metadata
     * @return its text
     * @throws Malformed LIMIT over the ceiling, so the last committed metadata stays current
     */
    public String publish(final Map<String, Object> metadata) {
        final var text = JSON.write(metadata);
        final var bytes = text.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > options.ceiling()) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Iceberg metadata for " + root + " would be " + bytes
                    + " bytes, over the " + options.ceiling() + "-byte cap; run expireSnapshots to drop old snapshots "
                    + "(the last committed metadata is unchanged and still readable). Every commit retains all prior "
                    + "snapshots + the snapshot log."));
        }
        return text;
    }

    /**
     * The metadata a commit publishes on top of {@code previous}. The previous
     * metadata is evolved rather than rebuilt: its specs, properties, sort orders, refs and snapshot history are
     * carried forward, and only a new table starts from scratch. An append keeps the schema list and the current
     * schema id; an overwrite keeps every prior schema (a retained snapshot binds its own) and adds the new one under
     * the next schema id. Every key this commit does not write itself ({@code statistics}, {@code
     * partition-statistics}, another engine's) is carried unchanged, except the version 1 {@code schema} and {@code
     * partition-spec}. The current schema's names are merged into the name mapping ({@link #merge}), nested ones
     * included, so a file written without field ids under an older name still reads; {@code main} moves to the new
     * snapshot; {@code last-column-id} is the highest id of every retained schema and
     * the previous value; {@code snapshot-log} and {@code metadata-log} are extended, the latter capped. Every write
     * publishes format version 2.
     *
     * @param previous the metadata the commit builds on, or null for a new table
     * @param change   what the commit adds
     * @return the metadata
     * @throws Malformed CORRUPT for previous metadata of the wrong shape
     */
    public Map<String, Object> metadata(final IcebergMetadata previous, final Change change) {
        final var table = root.toString();
        final var json = previous == null ? null : previous.json();
        final var evolve = json != null;
        final var schemas = new ArrayList<Object>();
        final long current;
        // The ids of the current schema's INTERVAL fields, which the table property lists.
        final Set<Integer> intervals;
        if (evolve && change.append() && json.get("schemas") != null) {
            schemas.addAll(Metadata.objects(json, "schemas", table));
            // The schema the reader takes as current: with no current-schema-id, the first, whose id need not be 0.
            current = whole(Metadata.schema(json, table), "schema-id", 0L, table);
            // An append keeps the schema, so it keeps the listed ids its schema still holds; a dropped field's leaves.
            final var held = new HashSet<>(Schemas.ids(Metadata.schema(json, table)).values());
            held.retainAll(Schemas.listed(json));
            intervals = held;
        } else if (evolve && json.get("schemas") != null) {
            final var prior = Metadata.objects(json, "schemas", table);
            var highest = -1L;
            for (final var schema : prior) {
                highest = Math.max(highest, whole(schema, "schema-id", 0L, table));
            }
            current = highest + 1;
            schemas.addAll(prior);
            final var built = Schemas.build(change.schema(), Math.toIntExact(current), change.reuse(),
                    change.last());
            schemas.add(built.json());
            intervals = Schemas.intervals(built.schema());
        } else {
            current = 0;
            final var built = Schemas.build(change.schema(), 0, change.reuse(), change.last());
            schemas.add(built.json());
            intervals = Schemas.intervals(built.schema());
        }

        final var snapshot = new LinkedHashMap<String, Object>();
        snapshot.put("snapshot-id", change.snapshot());
        snapshot.put("sequence-number", change.sequence());
        snapshot.put("timestamp-ms", change.now());
        snapshot.put("manifest-list", change.list());
        // The caller's properties follow the writer's, in key order so the metadata does not vary between runs.
        final var summary = new LinkedHashMap<>(change.summary());
        options.summary().entrySet().stream().sorted(Map.Entry.comparingByKey())
                .forEach(entry -> summary.put(entry.getKey(), entry.getValue()));
        snapshot.put("summary", summary);
        snapshot.put("schema-id", current);
        // The snapshot this one replaced as current: -1 (no current snapshot) is no parent, since the Iceberg
        // spec's parent is a snapshot id.
        final var parent = evolve ? json.get("current-snapshot-id") : null;
        if (parent != null && !parent.equals(-1L)) {
            snapshot.put("parent-snapshot-id", parent);
        }
        final var snapshots = new ArrayList<Object>();
        if (evolve) {
            snapshots.addAll(Metadata.objects(json, "snapshots", table));
        }
        snapshots.add(snapshot);

        final var schema = schemas.stream().map(Commits::object)
                .filter(found -> Long.valueOf(current).equals(number(found.get("schema-id"))))
                .findFirst().orElseThrow();
        final var properties = new LinkedHashMap<String, Object>();
        if (evolve && json.get("properties") instanceof Map<?, ?> prior) {
            prior.forEach((key, value) -> properties.put((String) key, value));
        }
        final var mapping = mapping(schema);
        final var existing = properties.get("schema.name-mapping.default") instanceof String text
                && JSON.parse(text) instanceof Ok<Object, ErrorDetails>(var decoded) && decoded instanceof List<?> old
                        ? merge(List.copyOf(old), mapping) : mapping;
        properties.put("schema.name-mapping.default", JSON.write(existing));
        if (intervals.isEmpty()) {
            properties.remove(Schemas.INTERVAL);
        } else {
            properties.put(Schemas.INTERVAL, JSON.write(intervals.stream().sorted().toList()));
        }

        final var orders = new ArrayList<Object>();
        if (evolve && json.get("sort-orders") instanceof List<?> prior) {
            orders.addAll(prior);
        } else {
            final var unsorted = new LinkedHashMap<String, Object>();
            unsorted.put("order-id", 0L);
            unsorted.put("fields", List.of());
            orders.add(unsorted);
        }
        var order = evolve && json.get("default-sort-order-id") != null ? json.get("default-sort-order-id")
                : (Object) 0L;
        if (!options.sort().isEmpty()) {
            order = sorted(orders, fields(change.schema(), schema, table), table);
        }
        final var refs = new LinkedHashMap<String, Object>();
        if (evolve && json.get("refs") instanceof Map<?, ?> prior) {
            prior.forEach((key, value) -> refs.put((String) key, value));
        }
        final var main = new LinkedHashMap<String, Object>();
        main.put("snapshot-id", change.snapshot());
        main.put("type", "branch");
        refs.put("main", main);

        // The highest field id ever assigned, nested ones included, so another writer's next id never collides.
        var columns = 0L;
        for (final var item : schemas) {
            for (final var id : Schemas.ids(object(item)).values()) {
                columns = Math.max(columns, id);
            }
        }
        if (evolve && json.get("last-column-id") instanceof Long prior) {
            columns = Math.max(columns, prior);
        }
        final var history = new ArrayList<Object>();
        if (evolve && json.get("snapshot-log") instanceof List<?> prior) {
            history.addAll(prior);
        }
        final var entry = new LinkedHashMap<String, Object>();
        entry.put("timestamp-ms", change.now());
        entry.put("snapshot-id", change.snapshot());
        history.add(entry);

        final var metadata = new LinkedHashMap<String, Object>();
        // Keys this writer does not write itself are carried unchanged; the ones below replace theirs. The version 1
        // schema and partition-spec are the writer's to describe, so are not.
        if (evolve) {
            json.forEach((key, value) -> {
                if (!key.equals("schema") && !key.equals("partition-spec")) {
                    metadata.put(key, value);
                }
            });
        }
        metadata.put("format-version", 2L);
        metadata.put("table-uuid", evolve && json.get("table-uuid") != null ? json.get("table-uuid") : Ids.uuid());
        metadata.put("location", Paths.reference(root));
        metadata.put("last-updated-ms", change.now());
        metadata.put("last-column-id", columns);
        metadata.put("schemas", schemas);
        metadata.put("current-schema-id", current);
        metadata.put("partition-specs", change.spec().specs());
        metadata.put("default-spec-id", (long) change.spec().id());
        metadata.put("last-partition-id", (long) change.spec().last());
        metadata.put("properties", properties);
        metadata.put("current-snapshot-id", change.snapshot());
        metadata.put("snapshots", snapshots);
        metadata.put("sort-orders", orders);
        metadata.put("default-sort-order-id", order);
        metadata.put("refs", refs);
        metadata.put("last-sequence-number", change.sequence());
        metadata.put("snapshot-log", history);
        if (evolve) {
            metadata.put("metadata-log", log(previous));
        }
        return metadata;
    }

    /**
     * The fields of the sort order {@link IcebergOptions#sort} names, resolved to {@code json}'s field ids, the
     * identity transform each; INVALID for a column {@code schema} lacks, a nested column or an interval column.
     */
    private List<Map<String, Object>> fields(final Schema schema, final Map<String, Object> json,
            final String table) {
        final var ids = new HashMap<String, Object>();
        if (json.get("fields") instanceof List<?> fields) {
            for (final var field : fields) {
                if (field instanceof Map<?, ?> map) {
                    ids.put(String.valueOf(map.get("name")), map.get("id"));
                }
            }
        }
        final var out = new ArrayList<Map<String, Object>>();
        for (final var field : options.sort()) {
            final var found = schema.field(field.column());
            if (found.isEmpty() || !ids.containsKey(field.column())) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Iceberg table " + table + " has no column \""
                        + field.column() + "\" to sort by"));
            }
            final var type = found.get().type();
            if (type.nested() || type == DataType.INTERVAL) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Iceberg table " + table + " cannot sort by \""
                        + field.column() + "\", a " + type.name().toLowerCase(Locale.ROOT) + " column"));
            }
            final var resolved = new LinkedHashMap<String, Object>();
            resolved.put("transform", "identity");
            resolved.put("source-id", ((Number) ids.get(field.column())).longValue());
            resolved.put("direction", field.descending() ? "desc" : "asc");
            resolved.put("null-order", field.nullsFirst() ? "nulls-first" : "nulls-last");
            out.add(resolved);
        }
        return out;
    }

    /**
     * The id of the order of {@code fields} among {@code orders}: an equal one's, else that of a new order added to
     * them with the next {@code order-id}.
     */
    private static long sorted(final List<Object> orders, final List<Map<String, Object>> fields, final String table) {
        var highest = 0L;
        for (final var existing : orders) {
            if (!(existing instanceof Map<?, ?> map) || !(map.get("order-id") instanceof Number id)) {
                throw Malformed.corrupt("Iceberg table " + table + " has a sort order with no order-id");
            }
            highest = Math.max(highest, id.longValue());
            if (map.get("fields") instanceof List<?> listed && same(listed, fields)) {
                return id.longValue();
            }
        }
        final var added = new LinkedHashMap<String, Object>();
        added.put("order-id", highest + 1);
        added.put("fields", fields);
        orders.add(added);
        return highest + 1;
    }

    /**
     * Whether a sort order's {@code listed} fields, as the metadata holds them, are {@code fields}.
     */
    private static boolean same(final List<?> listed, final List<Map<String, Object>> fields) {
        if (listed.size() != fields.size()) {
            return false;
        }
        for (var index = 0; index < fields.size(); index++) {
            if (!(listed.get(index) instanceof Map<?, ?> field)) {
                return false;
            }
            final var wanted = fields.get(index);
            if (!wanted.get("transform").equals(field.get("transform"))
                    || !(field.get("source-id") instanceof Number id)
                    || id.longValue() != (long) wanted.get("source-id")
                    || !wanted.get("direction").equals(field.get("direction"))
                    || !wanted.get("null-order").equals(field.get("null-order"))) {
                return false;
            }
        }
        return true;
    }

    /**
     * What a commit adds to the metadata.
     *
     * @param schema   the schema of the rows
     * @param snapshot the new snapshot's id
     * @param sequence its sequence number
     * @param now      its time, in milliseconds since the epoch
     * @param list     its manifest list's absolute reference
     * @param append   whether the write appends (else it overwrites)
     * @param spec     the spec it commits under
     * @param reuse    the field ids the schema keeps, by dotted path
     * @param last     the {@code last-column-id} the ids were assigned above
     * @param summary  the snapshot's summary, its {@code operation} first
     */
    public record Change(Schema schema, long snapshot, long sequence, long now, String list, boolean append,
            Specs.Resolved spec, Map<String, Integer> reuse, int last, Map<String, String> summary) {
    }
}
