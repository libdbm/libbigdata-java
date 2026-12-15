package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Forms;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.format.iceberg.internal.Commits;
import com.libdbm.bigdata.format.iceberg.internal.Expiry;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Merges;
import com.libdbm.bigdata.format.iceberg.internal.Metadata;
import com.libdbm.bigdata.format.iceberg.internal.Output;
import com.libdbm.bigdata.format.iceberg.internal.Paths;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import com.libdbm.bigdata.format.iceberg.internal.Rewrites;
import com.libdbm.bigdata.format.iceberg.internal.Schemas;
import com.libdbm.bigdata.format.iceberg.internal.Specs;
import com.libdbm.bigdata.format.iceberg.internal.Statistics;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.format.iceberg.internal.Vacuum;
import com.libdbm.bigdata.format.parquet.ParquetFile;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Writes Apache Iceberg tables at format version 2: a Parquet data file
 * carrying the schema's field ids, an Avro manifest and manifest list with Iceberg's canonical schemas, and the next
 * {@code metadata/v<n>.metadata.json}, published through the options' backend.
 *
 * <p>A failure is an Err, never thrown: INVALID for options that fail {@link IcebergOptions#check}, before storage
 * is touched, for a NULL appended to a required column, and for a partition column the table lacks; SCHEMA for an
 * append whose schema differs from the table's; UNSUPPORTED for a table of format version 1 or 3, or a
 * partition transform this library cannot compute or whose source type it does not take; CORRUPT for metadata this
 * writer cannot build on (a dangling {@code current-schema-id}, a missing manifest list); LIMIT for metadata over
 * {@link IcebergOptions#ceiling} and for more than {@link IcebergOptions#maxPartitions} partitions; CONFLICT when
 * the commit's retries run out or the schema or partition spec changed concurrently; INDETERMINATE when the commit
 * may have landed (the staged files are kept); TIMEOUT and the storage's failures. Staged files are removed on every
 * other failure, and IO, caused by it, reports a file that could not be.
 */
public final class IcebergWriter {

    private static final Logger LOGGER = LoggerFactory.getLogger(IcebergWriter.class);

    // The table property holding the name mapping, which the writer keeps in step with the schema.
    private static final String MAPPING = "schema.name-mapping.default";
    // The modes a delete, an update and a merge take.
    private static final Set<String> MODES = Set.of("copy-on-write", "merge-on-read");

    private final IcebergOptions options;

    /**
     * A writer with {@code options}: the mode, the backend, the metadata ceiling, whether paths may leave the root,
     * and how the data files and manifests are written.
     *
     * @param options the options, which each entry point checks with {@link IcebergOptions#check}
     */
    public IcebergWriter(final IcebergOptions options) {
        this.options = Objects.requireNonNull(options, "options");
    }

    /**
     * Adds the optional column {@code field} to the table's schema in a metadata-only commit: one new metadata file and
     * no snapshot. The field, and each nested field within it, takes an id above {@code last-column-id}, which
     * advances. A commit won since the read that changed the schema or the partition spec is CONFLICT; over any other
     * (an append, a delete) the change applies to the new head.
     *
     * @param storage     where the table is
     * @param root        the table's root
     * @param field       the column to add
     * @param ifNotExists whether a name the table has commits nothing, rather than failing
     * @return the committed version, -1 when nothing was; or the failure: MISSING for no table at {@code root};
     * INVALID for a name the table has (compared regardless of case); UNSUPPORTED for a required column, as the rows
     * the table holds have no value for it, and a format version other than 1 and 2; CONFLICT as above
     */
    public Result<Long, ErrorDetails> addColumn(final Storage storage, final Location root, final Field field,
            final boolean ifNotExists) {
        Objects.requireNonNull(field, "field");
        return evolve(storage, root, "add column " + field.name(), head -> {
            final var table = String.valueOf(root);
            if (!field.nullable()) {
                throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot add the required column "
                        + field.name() + " to Iceberg table " + table + ": the rows it holds have no value for it"));
            }
            final var fields = fields(head.json(), table);
            final var taken = named(fields, field.name());
            if (taken != null) {
                if (ifNotExists) {
                    return null;
                }
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Cannot add column " + field.name()
                        + " to Iceberg table " + table + ": it has a column " + taken.get("name")));
            }
            final var last = Commits.whole(head.json(), "last-column-id", 0L, table);
            final var built = Schemas.build(new Schema(List.of(field)), 0, Map.of(), Math.toIntExact(last));
            final var added = (Map<?, ?>) ((List<?>) built.json().get("fields")).getFirst();
            final var given = new ArrayList<Object>(fields);
            given.add(added);
            return changed(head, table, given, ids(added).stream().mapToLong(Long::longValue).max().orElse(0L));
        });
    }

    /**
     * Drops the column {@code name} from the table's schema in a metadata-only commit. Its id is never given again
     * ({@code last-column-id} stays), so a column added later by the name does not read its values. A commit won since
     * the read that changed the schema or the partition spec is CONFLICT.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param name     the column, compared regardless of case
     * @param ifExists whether a column the table lacks commits nothing, rather than failing
     * @return the committed version, -1 when nothing was; or the failure: MISSING for no table at {@code root};
     * INVALID for a column the table lacks, the last column, and a column whose id (or a nested one's) a source of
     * the current partition spec, an {@code identifier-field-ids} entry or a source of the current sort order is;
     * UNSUPPORTED for a format version other than 1 and 2; CONFLICT as above
     */
    public Result<Long, ErrorDetails> dropColumn(final Storage storage, final Location root, final String name,
            final boolean ifExists) {
        Objects.requireNonNull(name, "name");
        return evolve(storage, root, "drop column " + name, head -> {
            final var table = String.valueOf(root);
            final var json = head.json();
            final var fields = fields(json, table);
            final var found = named(fields, name);
            if (found == null) {
                if (ifExists) {
                    return null;
                }
                throw dropped(table, name, "it has no such column");
            }
            if (fields.size() == 1) {
                throw dropped(table, name, "it is the last column");
            }
            final var ids = ids(found);
            if (sources(json, "partition-specs", "spec-id", "default-spec-id").stream().anyMatch(ids::contains)) {
                throw dropped(table, name, "the current partition spec is derived from it");
            }
            final var identifiers = Metadata.schema(json, table).get("identifier-field-ids") instanceof List<?> list
                    ? list : List.of();
            if (identifiers.stream().map(IcebergWriter::number).anyMatch(ids::contains)) {
                throw dropped(table, name, "it is in the identifier-field-ids");
            }
            if (sources(json, "sort-orders", "order-id", "default-sort-order-id").stream().anyMatch(ids::contains)) {
                throw dropped(table, name, "the current sort order sorts by it");
            }
            return changed(head, table, fields.stream().filter(field -> field != found).toList(), 0L);
        });
    }

    /**
     * Renames the column {@code old} to {@code name} in a metadata-only commit that keeps its id, so the files read as
     * they are. The {@code schema.name-mapping.default} entry for the id keeps the old name and gains the new one, so
     * a file written without field ids still reads. A commit won since the read that changed the schema or the
     * partition spec is CONFLICT.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param old     the column, compared regardless of case
     * @param name    its new name
     * @return the committed version; or the failure: MISSING for no table at {@code root}; INVALID for a column the
     * table lacks and a name another column has (regardless of case); UNSUPPORTED for a format version other than 1
     * and 2; CONFLICT as above
     */
    public Result<Long, ErrorDetails> renameColumn(final Storage storage, final Location root, final String old,
            final String name) {
        Objects.requireNonNull(old, "old");
        Objects.requireNonNull(name, "name");
        return evolve(storage, root, "rename column " + old, head -> {
            final var table = String.valueOf(root);
            final var fields = fields(head.json(), table);
            final var found = named(fields, old);
            if (found == null) {
                throw renamed(table, old, name, "it has no such column");
            }
            final var other = named(fields, name);
            if (other != null && other != found) {
                throw renamed(table, old, name, "it has a column " + other.get("name"));
            }
            return changed(head, table, fields.stream().map(field -> {
                if (field != found) {
                    return field;
                }
                final var copy = new LinkedHashMap<Object, Object>(field);
                copy.put("name", name);
                return copy;
            }).toList(), 0L);
        });
    }

    /**
     * Sets the table properties {@code properties} in a metadata-only commit, each checked before anything is
     * committed: {@code write.delete.mode}, {@code write.update.mode} and {@code write.merge.mode} take
     * {@code copy-on-write} or {@code merge-on-read}; {@code commit.manifest-merge.enabled} takes {@code true} or
     * {@code false}; {@code commit.manifest.min-count-to-merge} and {@code commit.manifest.target-size-bytes} take a
     * positive integer. Another key is kept as given. A commit won since the read that changed the schema or the
     * partition spec is CONFLICT.
     *
     * @param storage    where the table is
     * @param root       the table's root
     * @param properties the properties, by key
     * @return the committed version, -1 when nothing changed; or the failure: MISSING for no table at {@code root};
     * INVALID for a value outside its form, {@code schema.name-mapping.default} (the writer keeps it in step with the
     * schema) and {@code format-version} (no property); UNSUPPORTED for a format version other than 1 and 2;
     * CONFLICT as above
     */
    public Result<Long, ErrorDetails> set(final Storage storage, final Location root,
            final Map<String, String> properties) {
        Objects.requireNonNull(properties, "properties");
        return evolve(storage, root, "set the properties", head -> {
            final var table = String.valueOf(root);
            final var given = properties(head.json());
            for (final var entry : properties.entrySet()) {
                final var key = entry.getKey();
                final var value = entry.getValue();
                settable(table, key);
                final var why = switch (key) {
                    case "write.delete.mode", "write.update.mode", "write.merge.mode" -> MODES.contains(value) ? null
                            : "copy-on-write or merge-on-read";
                    case "commit.manifest-merge.enabled" -> value.equals("true") || value.equals("false") ? null
                            : "true or false";
                    case "commit.manifest.min-count-to-merge", "commit.manifest.target-size-bytes" -> positive(value)
                            ? null : "a positive integer";
                    default -> null;
                };
                if (why != null) {
                    throw new Malformed(new ErrorDetails(Kind.INVALID, "Cannot set " + key + " on Iceberg table "
                            + table + ": it takes " + why + ", not " + value));
                }
                given.put(key, value);
            }
            return propertied(head, given);
        });
    }

    /**
     * Removes the table properties {@code keys} in a metadata-only commit. A commit won since the read that changed
     * the schema or the partition spec is CONFLICT.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param keys     the keys
     * @param ifExists whether a key the table lacks is passed over, rather than failing
     * @return the committed version, -1 when nothing changed; or the failure: MISSING for no table at {@code root};
     * INVALID for {@code schema.name-mapping.default}, {@code format-version} and a key the table lacks; UNSUPPORTED
     * for a format version other than 1 and 2; CONFLICT as above
     */
    public Result<Long, ErrorDetails> unset(final Storage storage, final Location root, final List<String> keys,
            final boolean ifExists) {
        Objects.requireNonNull(keys, "keys");
        return evolve(storage, root, "unset the properties", head -> {
            final var table = String.valueOf(root);
            final var given = properties(head.json());
            for (final var key : keys) {
                settable(table, key);
                if (given.remove(key) == null && !ifExists) {
                    throw new Malformed(new ErrorDetails(Kind.INVALID, "Cannot unset " + key + " on Iceberg table "
                            + table + ": it has no such property"));
                }
            }
            return propertied(head, given);
        });
    }

    /**
     * Throws INVALID when {@code key} is not a property a statement may change.
     */
    private static void settable(final String table, final String key) {
        final var why = switch (key) {
            case MAPPING -> "this library keeps it in step with the schema";
            case "format-version" -> "the format version is not a property to change";
            default -> null;
        };
        if (why != null) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "Cannot change " + key + " of Iceberg table " + table
                    + ": " + why));
        }
    }

    /**
     * Whether {@code value} is a positive integer.
     */
    private static boolean positive(final String value) {
        try {
            return Long.parseLong(value) > 0;
        } catch (final NumberFormatException error) {
            return false;
        }
    }

    /**
     * A mutable copy of the table properties of {@code json}.
     */
    private static Map<String, Object> properties(final Map<String, Object> json) {
        final var properties = new LinkedHashMap<String, Object>();
        if (json.get("properties") instanceof Map<?, ?> prior) {
            prior.forEach((key, value) -> properties.put((String) key, value));
        }
        return properties;
    }

    /**
     * {@code previous} with the table properties {@code properties}, or null when they are its own.
     */
    private static Map<String, Object> propertied(final IcebergMetadata previous,
            final Map<String, Object> properties) {
        if (properties.equals(properties(previous.json()))) {
            return null;
        }
        final var out = new LinkedHashMap<String, Object>(previous.json());
        out.put("properties", properties);
        out.put("last-updated-ms", System.currentTimeMillis());
        out.put("metadata-log", Commits.log(previous));
        return out;
    }

    /**
     * Commits the metadata {@code apply} makes of the table's current metadata, for {@code change}: one new metadata
     * file, no snapshot. {@code apply} runs first against the head, so a refusal commits nothing and a null (no
     * change) answers -1; then against the metadata the commit claims a version over. A commit won since that changed
     * {@code current-schema-id} or {@code default-spec-id} is CONFLICT; over any other the change applies to the new
     * head. A format-version 1 or 2 table is changed; another is UNSUPPORTED.
     */
    private Result<Long, ErrorDetails> evolve(final Storage storage, final Location root, final String change,
            final Function<IcebergMetadata, Map<String, Object>> apply) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var absolute = Paths.absolute(root);
        final var commits = new Commits(storage, absolute, options);
        return Malformed.capture(() -> {
            final var head = commits.head().orElseThrow(() -> new Malformed(new ErrorDetails(Kind.MISSING,
                    "Not an Iceberg table: " + root)));
            final var format = Metadata.format(head.json(), String.valueOf(root));
            if (format != 1 && format != 2) {
                throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Cannot " + change + " of Iceberg table "
                        + root + ": its format-version is " + format + " (1 and 2 can be changed)"));
            }
            if (apply.apply(head) == null) {
                return -1L;
            }
            final IcebergBackend.Build build = (previous, version) -> Malformed.capture(() -> {
                if (previous.isEmpty() || !Objects.equals(previous.get().json().get("current-schema-id"), head.json()
                        .get("current-schema-id")) || !Objects.equals(previous.get().json().get("default-spec-id"),
                                head.json().get("default-spec-id"))) {
                    throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Cannot " + change + " of Iceberg table "
                            + root + ": a concurrent commit changed its schema or partition spec; run it again"));
                }
                return commits.publish(apply.apply(previous.get()));
            });
            return Malformed.unwrap(Backends.of(options, storage).commit(storage, absolute, build, false));
        });
    }

    /**
     * {@code previous} with a new current schema of {@code fields}: its schema id one above the highest, a
     * {@code metadata-log} entry, the name mapping merged (an id keeps the names it had), {@code last-column-id}
     * raised to {@code last} when above it, and, for format version 1, the {@code schema} field too.
     */
    private static Map<String, Object> changed(final IcebergMetadata previous, final String table,
            final List<?> fields, final long last) {
        final var json = previous.json();
        final var schemas = new ArrayList<Object>(Metadata.objects(json, "schemas", table));
        if (schemas.isEmpty()) {
            // A format-version 1 table's lone schema, its id 0 unless it says otherwise.
            final var lone = new LinkedHashMap<String, Object>(Metadata.schema(json, table));
            lone.putIfAbsent("schema-id", 0L);
            schemas.add(lone);
        }
        final var id = schemas.stream().mapToLong(schema -> {
            final var given = number(((Map<?, ?>) schema).get("schema-id"));
            return given == null ? 0L : given;
        }).max().orElse(0L) + 1;
        final var schema = new LinkedHashMap<String, Object>(Metadata.schema(json, table));
        schema.put("schema-id", id);
        schema.put("fields", fields);
        final var properties = properties(json);
        final var mapping = Commits.mapping(schema);
        properties.put(MAPPING, JSON.write(properties.get(MAPPING) instanceof String text
                && JSON.parse(text) instanceof Ok<Object, ErrorDetails>(var decoded) && decoded instanceof List<?> old
                        ? Commits.merge(
                                List.copyOf(old), mapping)
                        : mapping));
        final var out = new LinkedHashMap<String, Object>(json);
        schemas.add(schema);
        out.put("schemas", schemas);
        out.put("current-schema-id", id);
        out.put("last-column-id", Math.max(last, Commits.whole(json, "last-column-id", 0L, table)));
        out.put("properties", properties);
        out.put("last-updated-ms", System.currentTimeMillis());
        out.put("metadata-log", Commits.log(previous));
        if (Metadata.format(json, table) == 1) {
            out.put("schema", schema);
        }
        return out;
    }

    /**
     * The top-level fields of {@code json}'s current schema.
     */
    private static List<Map<?, ?>> fields(final Map<String, Object> json, final String table) {
        return ((List<?>) Metadata.schema(json, table).get("fields")).stream()
                .<Map<?, ?>>map(field -> (Map<?, ?>) field)
                .toList();
    }

    /**
     * The field of {@code fields} named {@code name}, compared regardless of case, or null.
     */
    private static Map<?, ?> named(final List<Map<?, ?>> fields, final String name) {
        return fields.stream().filter(field -> name.equalsIgnoreCase(String.valueOf(field.get("name")))).findFirst()
                .orElse(null);
    }

    /**
     * The ids {@code json} (a field, or a type) holds at any depth: field, list element and map key and value ids.
     */
    private static Set<Long> ids(final Object json) {
        final var found = new HashSet<Long>();
        if (json instanceof Map<?, ?> map) {
            for (final var key : List.of("id", "element-id", "key-id", "value-id")) {
                if (number(map.get(key)) instanceof Long id) {
                    found.add(id);
                }
            }
            map.values().forEach(value -> found.addAll(ids(value)));
        } else if (json instanceof List<?> list) {
            list.forEach(item -> found.addAll(ids(item)));
        }
        return found;
    }

    /**
     * The source ids of the fields of the entry of the list {@code key} whose {@code id} is {@code json}'s
     * {@code current}: the current partition spec's or sort order's.
     */
    private static List<Long> sources(final Map<String, Object> json, final String key, final String id,
            final String current) {
        final var found = new ArrayList<Long>();
        if (!(json.get(key) instanceof List<?> entries)) {
            return found;
        }
        final var wanted = number(json.get(current));
        for (final var entry : entries) {
            if (entry instanceof Map<?, ?> map && Objects.equals(number(map.get(id)), wanted)
                    && map.get("fields") instanceof List<?> fields) {
                for (final var field : fields) {
                    if (field instanceof Map<?, ?> source) {
                        if (number(source.get("source-id")) instanceof Long one) {
                            found.add(one);
                        }
                        if (source.get("source-ids") instanceof List<?> many) {
                            many.stream().map(IcebergWriter::number).filter(Objects::nonNull).forEach(found::add);
                        }
                    }
                }
            }
        }
        return found;
    }

    /**
     * A whole number as a {@code Long}, or null when it is none: built maps hold {@code Integer}s, parsed ones Longs.
     */
    private static Long number(final Object value) {
        return value instanceof Integer || value instanceof Long ? ((Number) value).longValue() : null;
    }

    private static Malformed dropped(final String table, final String name, final String why) {
        return new Malformed(new ErrorDetails(Kind.INVALID, "Cannot drop column " + name + " of Iceberg table " + table
                + ": " + why));
    }

    private static Malformed renamed(final String table, final String old, final String name, final String why) {
        return new Malformed(new ErrorDetails(Kind.INVALID, "Cannot rename column " + old + " of Iceberg table "
                + table + " to " + name + ": " + why));
    }

    /**
     * Runs {@code write} into {@code output} and closes it, returning its entries. On a failure every open file is
     * abandoned; either way every file opened is recorded in {@code staged}, so the cleanup removes it, or reports it
     * when it cannot.
     */
    private static List<Entry> stage(final Output output, final List<Location> staged, final Runnable write) {
        try {
            write.run();
            return output.close();
        } catch (final RuntimeException error) {
            output.abort();
            throw error;
        } finally {
            staged.addAll(output.written());
        }
    }

    /**
     * Writes {@code table} as a new snapshot, INT8 and INT16 columns widened to INT32 (Iceberg's smallest integer).
     * On a location with no metadata it creates the table: schema id 0, field ids 1 to N depth first, spec 0 (identity
     * over {@link IcebergOptions#partitions}, partition field ids from 1000), a new {@code table-uuid} and
     * {@code location} the absolute root. An append must match the
     * current schema by structure (names and Iceberg types in order, nested ones too), the rows deciding nullability,
     * and reuses its field ids; a column the table declares {@code timestamp} is written as declared, and one it
     * declares {@code uuid} takes STRING data, each value a UUID's text, stored as the Iceberg spec stores a uuid (a
     * 16-byte fixed of Parquet's UUID logical type, its bounds the 16 bytes; another value is INVALID). An overwrite
     * adds the schema under the next schema id, keeping the ids of columns whose name and type are unchanged, and keeps
     * prior schemas and snapshots for time travel. An append without {@code partitions} writes under the table's
     * current default spec, whatever its transforms; any other write under identity partitions over {@code partitions},
     * an existing spec of the same partitioning reused, a new one registered otherwise. The rows go to one data file
     * per partition, {@code data/00000-<i>-<uuid>.parquet}, the partition columns kept in the data, listed by one new
     * manifest declaring the spec, with each file's partition values and per-column counts and bounds; its
     * manifest-list record summarizes each partition field, and an append's manifest list carries the prior manifests
     * after it, the small data manifests of a spec merged once there are {@code commit.manifest.min-count-to-merge}
     * (100) of them: packed in list order into manifests of at most {@code commit.manifest.target-size-bytes} (8 MiB)
     * of source, named {@code metadata/<token>-merged-<snapshot>.avro}, each entry EXISTING with its snapshot and
     * sequence numbers written out; {@code commit.manifest-merge.enabled} {@code false} turns it off. The new manifest
     * and the delete manifests are never merged.
     *
     * @param storage where the table is
     * @param root    the table's root, made absolute when local
     * @param table   the rows
     * @return the committed version, or the failure
     */
    public Result<Long, ErrorDetails> write(final Storage storage, final Location root, final Table table) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(table, "table");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        final var commits = new Commits(storage, Paths.absolute(root), options);
        final var staged = new ArrayList<Location>();
        return commits.run(staged, () -> write(commits, Commits.widen(table), staged));
    }

    /**
     * Writes {@code batches} as a new snapshot, as {@link #write(Storage, Location, Table)} writes a table, streaming:
     * the batches go to one Parquet file per open partition, a row group buffered for each, with each
     * file's statistics accumulated as they pass, so a write holds one row group per open partition rather than the
     * whole table. An append checks each batch for a NULL in a column the table declares required as it arrives,
     * against the schema of the version the write began at; the commit is CONFLICT when a concurrent commit changed
     * the table's required columns. The partition cap counts partitions as they open, LIMIT when one past it opens.
     * An empty batch is skipped, so a stream of no rows writes no data file. An Err in the stream, or an exception it
     * throws, abandons every open file and removes those written; the stream is closed.
     *
     * @param storage where the table is
     * @param root    the table's root, made absolute when local
     * @param schema  the schema of every batch
     * @param batches the rows
     * @return the committed version, or the failure: SCHEMA also for a batch whose fields differ from {@code schema}
     * in name, order or exact type, and a failed batch's own Err
     */
    public Result<Long, ErrorDetails> write(final Storage storage, final Location root, final Schema schema,
            final Stream<Result<Table, ErrorDetails>> batches) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(batches, "batches");
        try (batches) {
            final var checked = options.check();
            if (!checked.ok()) {
                return checked.cast();
            }
            final var commits = new Commits(storage, Paths.absolute(root), options);
            final var staged = new ArrayList<Location>();
            return commits.run(staged, () -> write(commits, schema, batches, staged));
        }
    }

    /**
     * Stages the data files and manifest, then commits, recording each staged file in {@code staged}.
     */
    private Result<Long, ErrorDetails> write(final Commits commits, final Table table, final List<Location> staged) {
        // Iceberg writes Parquet, which has no group of no fields.
        Malformed.unwrap(Forms.form(table.schema(), "Iceberg", false, false));
        Malformed.unwrap(Forms.fit(table, "Iceberg"));
        final var start = start(commits, table.schema(), options.mode() == IcebergWriteMode.APPEND);
        if (start.append() && start.committed() != null) {
            commits.required(start.committed(), table);
        }
        // The cap is met as the partitions are found, before any file is written.
        final var output = output(commits, start);
        final var entries = stage(output, staged, () -> output.add(table));
        return commit(commits, start, output, entries, output.values(), staged,
                prior -> commits.required(prior, table));
    }

    /**
     * Streams {@code batches} to data files, then commits, recording the files in {@code staged} once written, or
     * once the write fails.
     */
    private Result<Long, ErrorDetails> write(final Commits commits, final Schema schema,
            final Stream<Result<Table, ErrorDetails>> batches, final List<Location> staged) {
        Malformed.unwrap(Forms.form(schema, "Iceberg", false, false));
        final var widened = Commits.widen(Table.empty("iceberg", schema)).schema();
        final var start = start(commits, widened, options.mode() == IcebergWriteMode.APPEND);
        final var checks = start.append() && start.committed() != null;
        // The rows are checked for NULLs as they pass, against the required columns the write began with; the commit
        // refuses a version whose required columns differ.
        final var required = checks ? Commits.required(start.committed()) : List.<String>of();
        final var output = output(commits, start);
        final var entries = stage(output, staged, () -> {
            for (final var iterator = batches.iterator(); iterator.hasNext();) {
                final var batch = Malformed.unwrap(iterator.next());
                if (!schema.encodes(batch.schema())) {
                    throw new Malformed(new ErrorDetails(Kind.SCHEMA, "An Iceberg write batch's schema does not "
                            + "match the schema of the write; every batch must have the same columns in the same "
                            + "order and exact type:\n  write: " + schema + "\n  batch: " + batch.schema()));
                }
                if (batch.size() == 0) {
                    continue;
                }
                Malformed.unwrap(Forms.fit(batch, "Iceberg"));
                final var data = Commits.widen(batch);
                if (checks) {
                    commits.required(start.committed(), data);
                }
                output.add(data);
            }
        });
        final var root = commits.root();
        return commit(commits, start, output, entries, output.values(), staged, prior -> {
            if (!Commits.required(prior).equals(required)) {
                throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Iceberg write aborted on " + root + ": a "
                        + "concurrent commit changed the table's required columns since this write checked its rows "
                        + "(retry the write)"));
            }
        });
    }

    /**
     * Reads the current metadata and checks a write of {@code schema} against it, as an append when {@code append}.
     * An incompatible append is refused before anything is written: it would rebind the old data files to a new
     * schema.
     */
    private Start start(final Commits commits, final Schema schema, final boolean append) {
        final var root = commits.root();
        final var name = root.toString();
        // The current metadata gives the ids an append reuses and an overwrite keeps.
        final var json = commits.head().map(IcebergMetadata::json).orElse(null);
        Map<String, Integer> reuse = Map.of();
        var last = 0;
        Map<String, Object> committed = null;
        if (json != null) {
            Commits.writable(json, name);
            committed = Metadata.schema(json, name);
            if (append) {
                if (!Schemas.same(committed, Schemas.listed(json), schema)) {
                    throw new Malformed(new ErrorDetails(Kind.SCHEMA, "Iceberg append schema mismatch on " + root
                            + ": the incoming schema differs from the existing table schema (only identical-schema "
                            + "appends are supported; use overwrite to replace the schema)"));
                }
                reuse = Schemas.ids(committed);
            } else {
                reuse = Schemas.reuse(committed, schema);
            }
            last = Math.toIntExact(Commits.whole(json, "last-column-id", 0L, name));
        }
        // The data file's field ids are the metadata's, so engines binding columns by id find them.
        final var built = Schemas.build(schema, 0, reuse, last).schema();
        final var stamped = append && committed != null ? Schemas.declare(built, committed) : built;
        // An append without partitions writes under the table's current spec, whatever its transforms; any other
        // write under the options' identity partitions.
        final var sources = append && json != null && options.partitions().isEmpty()
                ? Specs.current(json, stamped, name, null) : Specs.identity(stamped, options.partitions(), name);
        return new Start(append, json, committed, schema, stamped, sources, reuse, last);
    }

    private Output output(final Commits commits, final Start start) {
        return new Output(commits.storage(), commits.root(), options, start.json(), start.stamped(), start.sources());
    }

    /**
     * Writes the manifest of {@code entries}, whose partition values are {@code values}, and commits it through the
     * backend, {@code verify} run against the schema object of each attempt's metadata when the write appends. The
     * snapshot's summary is its {@code operation}, then the data files and records it adds, as Iceberg's own writes
     * record them, then the totals.
     */
    private Result<Long, ErrorDetails> commit(final Commits commits, final Start start, final Output output,
            final List<Entry> entries, final List<Map<String, Object>> values,
            final List<Location> staged,
            final Consumer<Map<String, Object>> verify) {
        final var storage = commits.storage();
        final var root = commits.root();
        final var name = root.toString();
        final var append = start.append();
        final var schema = start.schema();
        final var sources = start.sources();
        final var resolved = output.resolved();
        final var snapshot = output.snapshot();
        final var commit = output.commit();
        // The manifest list summarizes each partition field over the manifest's files, so a reader can skip the
        // manifest without opening it.
        final List<Summary> summaries = resolved.fields().isEmpty() ? null : resolved.fields().stream()
                .map(field -> Statistics.summary(field, values.stream()
                        .map(value -> value.get(field.name())).toList()))
                .toList();
        final var total = entries.stream().mapToLong(entry -> entry.file().records()).sum();
        final var metadata = Malformed.unwrap(root.child("metadata"));
        final var manifest = Malformed.unwrap(metadata.child(commit + "-m0.avro"));
        staged.add(manifest);
        Manifests.write(storage, manifest, options.avro(), resolved.fields(), false, entries);
        final var length = Output.size(storage, manifest);
        final var list = Malformed.unwrap(metadata.child("snap-" + snapshot + "-0-" + commit + ".avro"));
        final var now = System.currentTimeMillis();
        // The manifests the latest attempt merged the small ones into.
        final var merged = new ArrayList<Location>();

        final IcebergBackend.Build build = (previous, version) -> Malformed.capture(() -> {
            final var prior = previous.map(IcebergMetadata::json).orElse(null);
            if (prior != null) {
                Commits.writable(prior, name);
                // The pre-check read a possibly stale version; a schema change landing since would publish this
                // file under a schema it was not written for.
                if (append && !Schemas.same(Metadata.schema(prior, name), Schemas.listed(prior), schema)) {
                    throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Iceberg append schema mismatch on " + root
                            + ": the table schema changed concurrently; retry the write against the new schema"));
                }
                if (append) {
                    verify.accept(Metadata.schema(prior, name));
                }
            }
            // The manifest's partition record was written under the pre-read's spec id and field ids.
            final var claimed = Specs.resolve(prior, sources, name);
            if (claimed.id() != resolved.id() || !Specs.same(claimed.fields(), resolved.fields())) {
                throw new Malformed(new ErrorDetails(Kind.CONFLICT, "Iceberg partition spec changed concurrently on "
                        + root + " (resolved spec " + resolved.id() + ", now " + claimed.id() + "); retry the write"));
            }
            final var sequence = (prior == null ? 0L : Commits.whole(prior, "last-sequence-number", 0L, name)) + 1;
            final var manifests = new ArrayList<Manifest>();
            manifests.add(Manifests.added(Paths.reference(manifest), length, snapshot, sequence, total,
                    entries.size(), claimed.id(), summaries));
            // An attempt that lost its version leaves nothing behind.
            for (final var location : merged) {
                storage.delete(location);
            }
            staged.removeAll(merged);
            merged.clear();
            if (append && prior != null) {
                try {
                    manifests.addAll(Merges.merge(storage, root, options, prior, start.stamped(), Manifests.prior(
                            storage, root, prior, options.avro(), options.external()), snapshot, sequence, merged));
                } finally {
                    staged.addAll(merged);
                }
            }
            if (!staged.contains(list)) {
                staged.add(list);
            }
            Manifests.write(storage, list, options.avro(), manifests);
            final var head = new LinkedHashMap<String, String>();
            head.put("operation", append ? "append" : "overwrite");
            head.put("added-data-files", String.valueOf(entries.size()));
            head.put("added-records", String.valueOf(total));
            final var summary = Commits.totals(head, manifests);
            return commits.publish(commits.metadata(previous.orElse(null), new Commits.Change(schema, snapshot,
                    sequence, now, Paths.reference(list), append, claimed, start.reuse(), start.last(), summary)));
        });
        return Backends.of(options, storage).commit(storage, root, build, false);
    }

    /**
     * Registers the Parquet {@code files} in the table at {@code root} as a new snapshot, where they are: nothing is
     * copied or rewritten. Each file's footer gives its manifest entry: its rows, size, and per-column value and NULL
     * counts and bounds, merged over its row groups. Each file's top-level columns must match the table's current
     * schema by name and Iceberg type, and the field ids it carries must be the table's. A file outside the root is
     * refused unless {@link IcebergOptions#external}. The commit goes through the options' backend with its retries,
     * the schema and spec checked again against each attempt's metadata, and carries
     * {@link IcebergOptions#summary}. Only a file listed twice in one call is caught: a file already live in the table
     * is registered again, and its rows are then counted twice.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param files   the files, at least one
     * @return the committed version, or an Err of kind INVALID for options out of range, no files or a file listed
     * twice, MISSING for no table or a missing file, SCHEMA for a column whose name, type or field id differs from
     * the table's, DENIED for a file outside the root, CORRUPT for a file that is not Parquet, or CONFLICT when a
     * concurrent commit changed the schema or spec
     */
    public Result<Long, ErrorDetails> append(final Storage storage, final Location root,
            final List<IcebergFile> files) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(files, "files");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (files.isEmpty()) {
            return Result.fail(Kind.INVALID, "An Iceberg append needs at least one file");
        }
        final var seen = new HashSet<Location>();
        for (final var file : files) {
            if (!seen.add(file.location())) {
                return Result.fail(Kind.INVALID, "Iceberg append lists " + file.location() + " twice");
            }
        }
        final var commits = new Commits(storage, Paths.absolute(root), options);
        final var staged = new ArrayList<Location>();
        return commits.run(staged, () -> append(commits, files, staged));
    }

    /**
     * Builds the entry of each of {@code files} from its footer, then commits them, recording each staged file in
     * {@code staged}.
     */
    private Result<Long, ErrorDetails> append(final Commits commits, final List<IcebergFile> files,
            final List<Location> staged) {
        final var json = commits.head().map(IcebergMetadata::json).orElseThrow(() -> new Malformed(
                new ErrorDetails(Kind.MISSING, "No Iceberg table at " + commits.root() + " to append to")));
        final var described = described(commits, json, files, "append");
        return commit(commits, described.start(), described.output(), described.entries(), described.values(),
                staged, prior -> {
                });
    }

    /**
     * Replaces the data files {@code removed} of the table at {@code root} with the Parquet files {@code added}, in
     * one snapshot whose operation is {@code replace}: the commit a compaction makes, the rows of the removed files
     * written again, fewer and larger, by the caller. Each added file is checked and described as {@link #append}
     * describes it; each removed file must be a live data file of the current snapshot, named as the table's
     * manifests name it. The position delete files that apply only to removed files are dropped with them: the added
     * files are taken to hold the rows those deletes left. The commit is decided against {@code snapshot}, the one
     * the caller read the removed files at: when the table has moved since, it is built on the new head if every
     * commit since was an append, and is CONFLICT otherwise, since a delete added since could apply to a removed
     * file's rows that an added file holds. The summary gives the data files and records added and deleted, and the
     * delete files removed; the counts are not compared, as a compaction that applied deletes writes fewer rows than
     * it removes. It carries {@link IcebergOptions#summary}.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param snapshot the snapshot the removed files were read at
     * @param added    the files that hold the removed files' rows
     * @param removed  the data files to remove
     * @return the committed version, or an Err of kind INVALID for options out of range, both lists empty, a file
     * listed twice or in both lists, a snapshot the table never had, or a removed file that is not a live data file;
     * MISSING for no table or a missing added file; SCHEMA or DENIED for an added file as {@link #append} refuses it;
     * CONFLICT when a commit other than an append landed since {@code snapshot}, or the schema or spec changed
     */
    public Result<Long, ErrorDetails> replace(final Storage storage, final Location root, final long snapshot,
            final List<IcebergFile> added, final List<Location> removed) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        Objects.requireNonNull(added, "added");
        Objects.requireNonNull(removed, "removed");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (added.isEmpty() && removed.isEmpty()) {
            return Result.fail(Kind.INVALID, "An Iceberg replace needs a file to add or remove");
        }
        final var adding = new HashSet<Location>();
        for (final var file : added) {
            if (!adding.add(file.location())) {
                return Result.fail(Kind.INVALID, "Iceberg replace adds " + file.location() + " twice");
            }
        }
        final var removing = new HashSet<Location>();
        for (final var location : removed) {
            if (!removing.add(location)) {
                return Result.fail(Kind.INVALID, "Iceberg replace removes " + location + " twice");
            }
            if (adding.contains(location)) {
                return Result.fail(Kind.INVALID, "Iceberg replace both adds and removes " + location);
            }
        }
        final var commits = new Commits(storage, Paths.absolute(root), options);
        final var staged = new ArrayList<Location>();
        return commits.run(staged, () -> replace(commits, snapshot, added, removed, staged));
    }

    private Result<Long, ErrorDetails> replace(final Commits commits, final long snapshot,
            final List<IcebergFile> added, final List<Location> removed,
            final List<Location> staged) {
        final var storage = commits.storage();
        final var root = commits.root();
        final var json = commits.head().map(IcebergMetadata::json).orElseThrow(() -> new Malformed(
                new ErrorDetails(Kind.MISSING, "No Iceberg table at " + root + " to replace files in")));
        final var described = described(commits, json, added, "replace");
        final var references = new ArrayList<Location>(removed.size());
        for (final var location : removed) {
            references.add(Malformed.unwrap(Storage.confined(storage, root, location, location.toString(),
                    options.external())));
        }
        final var start = described.start();
        return Rewrites.replace(commits, snapshot, start.schema(), start.sources(), described.output(),
                described.entries(), described.values(), references, staged);
    }

    /**
     * The manifest entry of each of {@code files}, from its footer, under the current schema and spec of the table
     * whose metadata is {@code json}, for the commit {@code operation} names in its failures.
     */
    private Described described(final Commits commits, final Map<String, Object> json,
            final List<IcebergFile> files, final String operation) {
        final var storage = commits.storage();
        final var root = commits.root();
        final var name = root.toString();
        final var committed = Metadata.schema(json, name);
        final var schema = Schemas.marked(Schemas.parse(committed), Schemas.listed(json));
        final var begun = start(commits, schema, true);
        // The files are registered under the current spec, whatever partitions the options name.
        final var start = new Start(true, begun.json(), begun.committed(), begun.schema(), begun.stamped(),
                Specs.current(begun.json(), begun.stamped(), name, null), begun.reuse(), begun.last());
        final var ids = Schemas.ids(committed);
        final var output = output(commits, start);
        final var entries = new ArrayList<Entry>(files.size());
        final var values = new ArrayList<Map<String, Object>>(files.size());
        for (final var file : files) {
            final var location = Malformed.unwrap(Storage.confined(storage, root, file.location(),
                    file.location().toString(), options.external()));
            final var partition = partition(file, location, start.sources(), operation);
            try (var parquet = Malformed.unwrap(ParquetFile.open(storage, location, options.parquet()))) {
                final var found = parquet.schema();
                if (!Schemas.same(committed, Schemas.listed(json), found)) {
                    throw new Malformed(new ErrorDetails(Kind.SCHEMA,
                            "Iceberg " + operation + " of " + location + " to " + root
                                    + ": its columns differ from the table's by name or type:\n  table: " + schema
                                    + "\n  file:  " + found));
                }
                identified(found.fields(), "", ids, location, operation);
                // The file's columns carry the table's ids, by name.
                final var stamped = new ArrayList<Field>(found.fields().size());
                for (final var field : found.fields()) {
                    stamped.add(field.withId(ids.get(field.name())));
                }
                final var counts = Statistics.of(new Schema(stamped), parquet.groups());
                final var data = new DataFile(Plan.DATA, Paths.reference(location), "PARQUET", partition,
                        parquet.rows(), Output.size(storage, location), null, counts.values(), counts.nulls(),
                        counts.nans(), counts.lower(), counts.upper(), null, null, null, null, null, null, null,
                        null);
                entries.add(new Entry(Plan.ADDED, output.snapshot(), null, null, data));
                values.add(partition);
            }
        }
        return new Described(start, output, entries, values);
    }

    /**
     * Files described for a commit: the start, the output that names the commit, and each file's entry and
     * partition values.
     */
    private record Described(Start start, Output output, List<Entry> entries, List<Map<String, Object>> values) {
    }

    /**
     * The partition record of {@code file} under {@code sources}, the current spec: its value of each field's source
     * column, by the field's name; {@code operation} names the commit in its failures.
     *
     * @throws Malformed INVALID for a value of a column that is not a source of the spec, a source column given no
     *                   value, a spec field that is not an identity, or a value not of its column's type
     */
    private static Map<String, Object> partition(final IcebergFile file, final Location location,
            final List<Specs.Source> sources, final String operation) {
        final var given = file.partition();
        final var columns = new HashSet<String>();
        sources.forEach(source -> columns.add(source.column()));
        for (final var key : given.keySet()) {
            if (!columns.contains(key)) {
                throw new Malformed(new ErrorDetails(Kind.INVALID,
                        "Iceberg " + operation + " of " + location + " gives a "
                                + "partition value for " + key
                                + ", which is not a partition column of the table's spec"));
            }
        }
        final var out = new LinkedHashMap<String, Object>();
        for (final var source : sources) {
            if (!(source.transform() instanceof Transform.Identity)) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Iceberg " + operation + " of " + location
                        + ": the table is partitioned by " + source.transform().name() + " of " + source.column()
                        + ", and an Iceberg " + operation + " takes identity partitions only"));
            }
            if (!given.containsKey(source.column())) {
                throw new Malformed(
                        new ErrorDetails(Kind.INVALID, "Iceberg " + operation + " of " + location + " gives no "
                                + "value for the partition column " + source.column()));
            }
            final var value = source.apply(given.get(source.column()), source.type());
            final var typed = Columns.of(new Schema(List.of(Field.of(source.column(), source.type()))),
                    Map.of(source.column(), Arrays.asList(value)), 1, true);
            if (!typed.ok()) {
                throw new Malformed(new ErrorDetails(Kind.INVALID,
                        "Iceberg " + operation + " of " + location + " gives "
                                + given.get(source.column()) + " for the partition column " + source.column()
                                + ", which is " + source.type().label()));
            }
            out.put(source.name(), value);
        }
        return out;
    }

    /**
     * Checks that each of {@code fields}, at the dotted {@code prefix}, carries the field id {@code ids} gives its
     * path, when it carries one; {@code operation} names the commit in its failure.
     *
     * @throws Malformed SCHEMA naming the column and both ids
     */
    private static void identified(final List<Field> fields, final String prefix, final Map<String, Integer> ids,
            final Location location, final String operation) {
        for (final var field : fields) {
            final var path = prefix + field.name();
            final var id = ids.get(path);
            if (field.id() != null && !field.id().equals(id)) {
                throw new Malformed(
                        new ErrorDetails(Kind.SCHEMA, "Iceberg " + operation + " of " + location + ": column "
                                + path + " has field id " + field.id() + ", where the table's is " + id));
            }
            identified(field.children(), path + ".", ids, location, operation);
        }
    }

    /**
     * Expires old snapshots. Kept are the newest {@code retain} snapshots by
     * {@code timestamp-ms}, every snapshot at or after {@code before}, the current snapshot, and every snapshot a ref
     * names (a tag's, and a branch's head with its ancestors up to its {@code min-snapshots-to-keep}). Nothing to
     * expire returns 0 without committing. Otherwise the survivors are re-derived against the version the commit
     * claims, the pruned {@code snapshots} and {@code snapshot-log} are published first, through the options'
     * backend, and then the files only expired snapshots reach (manifest lists, manifests, data and delete files,
     * DELETED entries counted as reached) are deleted, each confined to the root unless
     * {@link IcebergOptions#external}. Schemas are kept: a retained snapshot binds its own. With
     * {@link IcebergOptions#oversized} a table whose metadata is over the read cap is read, so it can be pruned.
     *
     * @param storage where the table is
     * @param root    the table's root, made absolute when local
     * @param retain  the newest snapshots to keep, at least 1
     * @param before  snapshots at or after this time are kept; null for no cutoff
     * @return the number of snapshots expired, or the failure: INVALID for options that fail
     * {@link IcebergOptions#check} or a {@code retain} below 1; MISSING "Cannot expire snapshots: no Iceberg
     * table at &lt;root&gt;"; CONFLICT when the table vanished during the expiry or the commit lost; CORRUPT,
     * deleting nothing, when a snapshot's manifest list or manifest is missing; DENIED for a file outside the
     * root; LIMIT for metadata over the read cap without {@code oversized}; IO when expired files could not be
     * deleted (the expiry has committed)
     */
    public Result<Integer, ErrorDetails> expire(final Storage storage, final Location root, final int retain,
            final Instant before) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        final var checked = options.check();
        if (!checked.ok()) {
            return checked.cast();
        }
        if (retain < 1) {
            return Result.fail(Kind.INVALID, "retain must be at least 1 (the current snapshot can never be expired): "
                    + retain);
        }
        return Expiry.expire(storage, Paths.absolute(root), options, retain, before);
    }

    /**
     * Removes orphaned files, best effort, as Delta's {@code DeltaLog.vacuum} does. A file under the table's
     * {@code data/} or {@code metadata/} is deleted when no live metadata names it and it is older than {@code older},
     * so a live writer's staged file is never touched. Named are the current metadata file, every file its
     * {@code metadata-log} names, {@code version-hint.text}, the statistics files it lists, and every file a snapshot
     * of the current metadata reaches: manifest lists, manifests, data, delete and Puffin files, DELETED entries
     * included. Files are compared by identity, through {@link Storage#confine}. When the named files cannot all be
     * read (no table, options that fail {@link IcebergOptions#check}, a missing manifest), nothing is deleted; a file
     * that cannot be listed, resolved or deleted is kept, as is a hidden file (a Hadoop {@code .crc} among them). Each
     * such failure is logged at WARN. Never fails.
     *
     * @param storage where the table is
     * @param root    the table's root, made absolute when local
     * @param older   the retention; null for the standard 7 days
     * @return the deleted files
     */
    public List<Location> vacuum(final Storage storage, final Location root, final Duration older) {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(root, "root");
        final var checked = options.check();
        if (checked instanceof Err<Void, ErrorDetails>(var error)) {
            LOGGER.warn("Iceberg vacuum of {} deleted nothing: {}", root, error);
            return List.of();
        }
        return Vacuum.run(storage, Paths.absolute(root), options, older == null ? Vacuum.RETENTION : older);
    }

    /**
     * What a write reads before it writes: the current metadata (null for a new table) and its schema object, the
     * incoming schema, the id-stamped schema the data files carry, the spec's fields, the field ids kept and the
     * {@code last-column-id} new ids are assigned above.
     */
    private record Start(boolean append, Map<String, Object> json, Map<String, Object> committed, Schema schema,
            Schema stamped, List<Specs.Source> sources, Map<String, Integer> reuse, int last) {
    }
}
