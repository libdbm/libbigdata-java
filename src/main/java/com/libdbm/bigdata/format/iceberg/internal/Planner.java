package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.IcebergMetadata;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.util.JSON;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The Iceberg scan planner: its snapshot selection and schema binding, the name mapping and the partition keys, and the
 * table's refs. A snapshot is chosen by id, else by time ({@code asOf}), else the current one; a current read binds the
 * current schema, time travel the snapshot's own.
 */
public final class Planner {

    /**
     * The kinds of file a manifest entry lists, by content, for the messages.
     */
    private static final List<String> CONTENTS = List.of("data", "position-delete", "equality-delete");
    /**
     * The partition key of a file under an unpartitioned spec, whatever the spec.
     */
    private static final Key GLOBAL = new Key(List.of());
    private static final Charset UTF8 = StandardCharsets.UTF_8;
    /**
     * The field id of a position delete file's {@code file_path} column.
     */
    private static final int PATH = 2147483546;

    private Planner() {
    }

    /**
     * The snapshot a read of {@code json} selects and the schema it binds: the snapshot as {@link #select} chooses
     * it, and the schema as {@link #definition} binds it.
     *
     * @param json  the metadata
     * @param id    the snapshot id asked for, or null
     * @param asOf  the time asked for, or null
     * @param table the table, for the messages
     * @return the selection
     * @throws Malformed as {@link #select}, {@link #definition}, {@link Schemas#parse} and
     *                   {@link Schemas#defaults} fail
     */
    public static Selection bind(final Map<String, Object> json, final Long id, final Instant asOf,
            final String table) {
        final var snapshot = select(json, id, asOf, table);
        final var definition = definition(json, snapshot.orElse(null), id != null || asOf != null, table);
        // A fixed[16] field the table property lists is an INTERVAL.
        final var schema = Schemas.marked(Schemas.parse(definition), Schemas.listed(json));
        Schemas.defaults(definition);
        return new Selection(snapshot, definition, schema);
    }

    /**
     * The snapshot a read of {@code json} selects. By {@code id} when given (it wins
     * over {@code asOf}); else by {@code asOf}, the newest {@code snapshot-log} entry at or before it, the record of
     * which snapshot was current when, so a rollback is followed (without a log, the snapshots' own timestamps are
     * the history; of entries at the same time, the later one); else the current snapshot
     * ({@link Metadata#snapshot}).
     *
     * @param json  the metadata
     * @param id    the snapshot id asked for, or null
     * @param asOf  the time asked for, or null
     * @param table the table, for the messages
     * @return the snapshot, or empty for a table with none, whatever was asked for
     * @throws Malformed MISSING for an id no snapshot has (naming those available), for no snapshot at or before
     *                   {@code asOf}, or for one current then that has been expired; CORRUPT for a malformed
     *                   {@code snapshots} or {@code snapshot-log}, or as {@link Metadata#snapshot} fails
     */
    public static Optional<Map<String, Object>> select(final Map<String, Object> json, final Long id,
            final Instant asOf, final String table) {
        final var snapshots = Metadata.objects(json, "snapshots", table);
        if (snapshots.isEmpty()) {
            return Optional.empty();
        }
        if (id != null) {
            // An expired snapshot is the ordinary way to land here, so the message names the id and what is left.
            return Optional.of(find(snapshots, id).orElseThrow(() -> missing("Iceberg table " + table
                    + " has no snapshot " + id + " (it may have been expired); available: " + snapshots.stream()
                            .map(snapshot -> String.valueOf(snapshot.get("snapshot-id")))
                            .collect(Collectors.joining(", ")))));
        }
        if (asOf != null) {
            final var log = Metadata.objects(json, "snapshot-log", table);
            final var history = log.isEmpty() ? snapshots : log;
            final var limit = asOf.toEpochMilli();
            Object chosen = null;
            Long best = null;
            for (final var entry : history) {
                if (!(entry.get("timestamp-ms") instanceof Long stamp)) {
                    throw Metadata.malformed(log.isEmpty() ? "snapshots" : "snapshot-log", table);
                }
                if (stamp <= limit && (best == null || stamp >= best)) {
                    best = stamp;
                    chosen = entry.get("snapshot-id");
                }
            }
            if (best == null) {
                throw missing("Iceberg table " + table + " has no snapshot older than " + asOf);
            }
            final var found = chosen;
            return Optional.of(find(snapshots, found).orElseThrow(() -> missing("Iceberg table " + table
                    + " was at snapshot " + found + " at " + asOf + ", but that snapshot has been expired")));
        }
        return Metadata.snapshot(json, table);
    }

    private static Optional<Map<String, Object>> find(final List<Map<String, Object>> snapshots, final Object id) {
        return snapshots.stream().filter(snapshot -> id != null && id.equals(snapshot.get("snapshot-id")))
                .findFirst();
    }

    private static Malformed missing(final String message) {
        return new Malformed(new ErrorDetails(Kind.MISSING, message));
    }

    /**
     * The schema JSON a read binds. A current read binds the current schema, as
     * Iceberg's engines do (a rename or an added column commits no snapshot, and the snapshot's own schema kept the
     * old names); time travel binds the snapshot's own {@code schema-id} ({@link Metadata#schema(Map, Map, String)},
     * the current schema for a snapshot without one). The snapshot's schema is resolved either way, so a dangling
     * {@code schema-id} is corrupt metadata for every read.
     *
     * @param json     the metadata
     * @param snapshot the selected snapshot, or null for a table with none
     * @param travel   whether the read asked for a snapshot id or a time
     * @param table    the table, for the messages
     * @return the schema object
     * @throws Malformed CORRUPT for a dangling {@code schema-id} or {@code current-schema-id}, or no schema
     */
    public static Map<String, Object> definition(final Map<String, Object> json, final Map<String, Object> snapshot,
            final boolean travel, final String table) {
        final var own = Metadata.schema(json, snapshot, table);
        return travel ? own : Metadata.schema(json, table);
    }

    /**
     * The table's refs by name, in the metadata's order, always with {@code main}: the Iceberg spec makes
     * {@code current-snapshot-id} the {@code main} branch even when {@code refs} is absent (as in version 1
     * metadata), so a {@code main} the metadata does not name is added as a branch at the current snapshot. A table
     * with no snapshot has no {@code main}.
     *
     * @param json  the metadata
     * @param table the table, for the message
     * @return the refs, unmodifiable
     * @throws Malformed CORRUPT for a malformed {@code refs}, or as {@link Metadata#snapshot} fails
     */
    public static Map<String, Ref> refs(final Map<String, Object> json, final String table) {
        final var refs = new LinkedHashMap<String, Ref>();
        final var value = json.get("refs");
        if (value != null) {
            if (!(value instanceof Map<?, ?> map)) {
                throw Metadata.malformed("refs", table);
            }
            for (final var entry : map.entrySet()) {
                if (!(entry.getValue() instanceof Map<?, ?> ref) || !(ref.get("snapshot-id") instanceof Long id)
                        || !(ref.get("type") instanceof String type)) {
                    throw Metadata.malformed("refs", table);
                }
                refs.put((String) entry.getKey(), new Ref(id, type, keep(ref.get("min-snapshots-to-keep"), table),
                        number(ref.get("max-snapshot-age-ms"), table), number(ref.get("max-ref-age-ms"), table)));
            }
        }
        if (!refs.containsKey("main")) {
            Metadata.snapshot(json, table).ifPresent(current -> {
                if (!(current.get("snapshot-id") instanceof Long id)) {
                    throw Metadata.malformed("snapshots", table);
                }
                refs.put("main", new Ref(id, "branch", null, null, null));
            });
        }
        return Collections.unmodifiableMap(refs);
    }

    // --- the plan ---------------------------------------------------------------------------------------------

    private static Long number(final Object value, final String table) {
        if (value == null || value instanceof Long) {
            return (Long) value;
        }
        throw Metadata.malformed("refs", table);
    }

    private static Integer keep(final Object value, final String table) {
        final var number = number(value, table);
        if (number != null && number != number.intValue()) {
            throw Metadata.malformed("refs", table);
        }
        return number == null ? null : number.intValue();
    }

    /**
     * {@code entry} as far as a scan reads it ({@link File}): its column statistics dropped but a data file's of the
     * field ids {@code kept} (the filtered columns'), and a delete's {@code file_path} bounds.
     */
    private static Entry light(final Entry entry, final Set<Integer> kept) {
        final var file = entry.file();
        final var delete = file.content() != Plan.DATA;
        final var copy = new Plan.DataFile(file.content(), file.path(), file.format(), file.partition(),
                file.records(), file.size(), null, null, delete ? null : only(file.nulls(), kept),
                delete ? null : only(file.nans(), kept), delete ? only(file.lower()) : only(file.lower(), kept),
                delete ? only(file.upper()) : only(file.upper(), kept), null, null, null, null, file.referenced(),
                file.first(), file.offset(), file.length());
        return new Entry(entry.status(), entry.snapshot(), entry.sequence(), entry.files(), copy);
    }

    /**
     * The entries of {@code map} whose field id is in {@code kept}, or null when none is.
     */
    private static <V> Map<Integer, V> only(final Map<Integer, V> map, final Set<Integer> kept) {
        if (map == null || kept.isEmpty()) {
            return null;
        }
        final var out = new HashMap<Integer, V>();
        for (final var id : kept) {
            final var value = map.get(id);
            if (value != null) {
                out.put(id, value);
            }
        }
        return out.isEmpty() ? null : out;
    }

    /**
     * The {@code file_path} bound of {@code bounds}, alone, or null.
     */
    private static Map<Integer, byte[]> only(final Map<Integer, byte[]> bounds) {
        final var bound = bound(bounds);
        return bound == null ? null : Map.of(PATH, bound);
    }

    /**
     * The scan of the snapshot {@code options} select in {@code metadata}. The format version
     * is checked, the snapshot selected and the schema bound ({@link #bind}); the manifest list and each manifest are
     * then streamed one Avro record at a time, every record but a DELETED entry counted against
     * {@link IcebergOptions#entries}, each path placed ({@link Paths.Home#place}: under the recorded
     * {@code location} with no storage call) and each manifest confined as it is opened. With a {@code filter}, a
     * data manifest whose partition summaries rule it out is not opened ({@link Pruning#summaries}; a delete manifest
     * always is, since its deletes can apply beyond its own partitions), and a data file whose partition values or
     * bounds rule it out is left out ({@link Pruning#file}). Only the position delete files that may apply to a
     * planned data file are kept. A table with no snapshot is an empty scan of its
     * schema.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param metadata the current metadata
     * @param options  the snapshot, the caps and whether paths may leave the root
     * @param filter   the filter, every column of which the bound schema has, or null
     * @return the scan
     * @throws Malformed UNSUPPORTED for a format version this library does not read or a file that is not Parquet
     *                   (or, in version 3, a Puffin deletion vector), naming its format; CORRUPT for malformed row lineage
     *                   fields in version 3; LIMIT past {@code entries}, naming {@code maxPlanEntries}; CORRUPT for an equality
     *                   delete with no {@code equality_ids} or an id the schema lacks, or a malformed name mapping; or as
     *                   {@link #bind}, {@link Paths.Home#place} and the manifest reads fail
     */
    public static Scan plan(final Storage storage, final Location root, final IcebergMetadata metadata,
            final IcebergOptions options, final RowFilter filter) {
        return plan(storage, root, metadata, options, filter, Limits.BYTES);
    }

    /**
     * The scan {@link #plan(Storage, Location, IcebergMetadata, IcebergOptions, RowFilter)} gives, its file records
     * held to {@code bytes} ({@link File#size}) rather than {@link Limits#BYTES}.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param metadata the current metadata
     * @param options  the snapshot, the caps and whether paths may leave the root
     * @param filter   the filter, every column of which the bound schema has, or null
     * @param bytes    the most bytes the plan's data and position delete file records may hold
     * @return the scan
     * @throws Malformed LIMIT past {@code bytes}, or as the other {@code plan} fails
     */
    public static Scan plan(final Storage storage, final Location root, final IcebergMetadata metadata,
            final IcebergOptions options, final RowFilter filter, final long bytes) {
        return plan(storage, root, metadata, options, filter, bytes, null);
    }

    /**
     * The scan {@link #plan(Storage, Location, IcebergMetadata, IcebergOptions, RowFilter)} gives, each manifest a
     * manifest list records read from {@code cache} when it holds it, and kept there when it is read. The
     * manifest list is read every time.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param metadata the current metadata
     * @param options  the snapshot, the caps and whether paths may leave the root
     * @param filter   the filter, every column of which the bound schema has, or null
     * @param cache    the engine's cache, or null for none
     * @return the scan
     * @throws Malformed as the other {@code plan} fails
     */
    public static Scan plan(final Storage storage, final Location root, final IcebergMetadata metadata,
            final IcebergOptions options, final RowFilter filter, final Cache cache) {
        return plan(storage, root, metadata, options, filter, Limits.BYTES, cache);
    }

    private static Scan plan(final Storage storage, final Location root, final IcebergMetadata metadata,
            final IcebergOptions options, final RowFilter filter, final long bytes, final Cache cache) {
        final var table = root.toString();
        final var json = metadata.json();
        final var version = Metadata.format(json, table);
        final var selection = bind(json, options.snapshot(), options.asOf(), table);
        final var schema = selection.schema();
        final var uuids = Schemas.uuids(selection.definition());
        final var nanos = Pruning.nanos(selection.definition());
        final var home = Paths.Home.of(storage, root, json, options.external());
        if (selection.snapshot().isEmpty()) {
            return new Scan(schema, List.of(), List.of(), List.of(), Map.of(), Map.of(), metadata, null, uuids,
                    nanos, home);
        }
        final var snapshot = selection.snapshot().get();
        if (version >= 3) {
            lineage(json, snapshot, table);
        }
        final var mapping = mapping(json);
        final var names = new HashMap<Integer, String>();
        for (final var field : schema.fields()) {
            names.put(field.id(), field.name());
        }
        final var specs = filter == null ? Map.<Integer, List<Pruning.Part>>of() : Pruning.specs(json, names, table);
        // The filtered columns' field ids, whose statistics a data file's record keeps.
        final var kept = new HashSet<Integer>();
        if (filter != null) {
            for (final var column : filter.columns()) {
                schema.field(column).map(Field::id).ifPresent(kept::add);
            }
        }
        // The plan is streamed one record at a time and its records counted across the whole snapshot: caps per
        // Avro file alone do not bound a snapshot of many manifests.
        final var count = new Count(options.entries(), bytes, table);
        final var manifests = new ArrayList<Listed>();
        final var recorded = snapshot.get("manifest-list");
        if (recorded != null) {
            if (!(recorded instanceof String path)) {
                throw Metadata.malformed("snapshots", table);
            }
            final var list = home.place(path);
            try (var records = Manifests.list(storage, home.opened(list), options.avro())) {
                for (final var iterator = records.iterator(); iterator.hasNext();) {
                    final var manifest = iterator.next();
                    count.add();
                    if (filter != null && manifest.content() == Plan.DATA && !Pruning.summaries(
                            manifest.partitions(), specs.get(manifest.spec()), filter, schema, uuids, nanos)) {
                        continue;
                    }
                    manifests.add(new Listed(home.place(manifest.path()), manifest, cache));
                }
            }
        } else {
            // A version 1 snapshot's inline manifests have no recorded length to key them by.
            for (final var manifest : Manifests.inline(snapshot, table)) {
                count.add();
                manifests.add(new Listed(home.place(manifest.path()), manifest, null));
            }
        }
        final var keyed = keyed(json, uuids, table);
        final var data = new ArrayList<File>();
        final var positions = new ArrayList<File>();
        final var equalities = new ArrayList<Equality>();
        for (final var listed : manifests) {
            final var spec = listed.manifest().spec();
            try (var entries = entries(storage, home, listed, options)) {
                for (final var iterator = entries.iterator(); iterator.hasNext();) {
                    final var entry = uuid(iterator.next(), keyed.getOrDefault(spec, Set.of()), listed.location());
                    if (entry.status() == Plan.DELETED) {
                        continue;
                    }
                    count.add();
                    final var file = entry.file();
                    final var path = home.place(file.path());
                    // Only Parquet is decoded, and a version 3 deletion vector's Puffin blob: an Avro or ORC file
                    // read as Parquet would fail as corrupt.
                    final var kind = file.format().toUpperCase(Locale.ROOT);
                    final var vector = version >= 3 && file.content() == Plan.POSITION && kind.equals("PUFFIN");
                    if (!kind.equals("PARQUET") && !vector) {
                        throw Malformed.unsupported("Iceberg " + CONTENTS.get(Math.clamp(file.content(), 0, 2))
                                + " file " + path + " is " + kind + "; only Parquet is supported");
                    }
                    final var part = part(spec, file.partition());
                    final long sequence = entry.sequence();
                    switch (file.content()) {
                        case Plan.DATA -> {
                            if (filter == null || Pruning.file(file, specs.get(spec), filter, schema, Map.of(),
                                    uuids, nanos)) {
                                data.add(count.charge(new File(path, sequence, part, spec, light(entry, kept),
                                        listed.location())));
                            }
                        }
                        case Plan.POSITION -> positions.add(count.charge(new File(path, sequence, part, spec,
                                light(entry, kept), listed.location())));
                        case Plan.EQUALITY -> equalities.add(equality(path, file.equality(), names, sequence,
                                part));
                        default -> {
                        }
                    }
                }
            }
        }
        return new Scan(schema, data, applicable(positions, data), equalities, mapping, specs, metadata, snapshot,
                uuids, nanos, home);
    }

    /**
     * Of {@code deletes}, the position delete files that can apply to one of {@code kept}, the data files the plan
     * reads. A delete is kept when it is in a kept file's partition (or written
     * unpartitioned), at a sequence number no lower than the least kept file's, and may name a kept file
     * ({@link #names}); the rest are never opened.
     */
    private static List<File> applicable(final List<File> deletes, final List<File> kept) {
        if (deletes.isEmpty() || kept.isEmpty()) {
            return List.of();
        }
        final var keys = new HashSet<Key>();
        var least = Long.MAX_VALUE;
        for (final var file : kept) {
            keys.add(file.part());
            least = Math.min(least, file.sequence());
        }
        final var paths = paths(kept.stream().map(file -> file.entry().file().path()).toList());
        final var out = new ArrayList<File>();
        for (final var delete : deletes) {
            if (delete.sequence() >= least && (delete.part().equals(GLOBAL) || keys.contains(delete.part()))
                    && names(delete.entry().file(), paths)) {
                out.add(delete);
            }
        }
        return out;
    }

    /**
     * {@code paths} as their UTF-8 bytes, ordered as Iceberg orders string bounds: byte by byte, unsigned, which is
     * code point order (Java's {@code String.compareTo} is UTF-16 order, which puts a
     * character above U+FFFF before one from U+E000 to U+FFFF).
     *
     * @param paths the recorded paths of the kept data files
     * @return the set, built once a plan
     */
    static NavigableSet<byte[]> paths(final Collection<String> paths) {
        final var set = new TreeSet<byte[]>(Arrays::compareUnsigned);
        for (final var path : paths) {
            set.add(path.getBytes(UTF8));
        }
        return set;
    }

    /**
     * Whether the position delete file {@code file} may name one of {@code paths}, the recorded paths of the kept
     * data files as {@link #paths} orders them. By its {@code referenced_data_file} exactly,
     * else by its {@code file_path} column's bounds holding one of them, compared as bytes, in O(log M); a file without
     * both bounds may name any.
     */
    static boolean names(final Plan.DataFile file, final NavigableSet<byte[]> paths) {
        if (file.referenced() != null) {
            return paths.contains(file.referenced().getBytes(UTF8));
        }
        final var lower = bound(file.lower());
        final var upper = bound(file.upper());
        if (lower == null || upper == null) {
            return true;
        }
        final var least = paths.ceiling(lower);
        return least != null && Arrays.compareUnsigned(least, upper) <= 0;
    }

    private static byte[] bound(final Map<Integer, byte[]> bounds) {
        return bounds == null ? null : bounds.get(PATH);
    }

    /**
     * Checks a version 3 table's row lineage fields: the metadata's {@code next-row-id} and the
     * snapshot's {@code first-row-id} and {@code added-rows}, each a non-negative integer when present. They are
     * read, as the manifests' {@code first_row_id} are, and not needed to read the rows.
     */
    private static void lineage(final Map<String, Object> json, final Map<String, Object> snapshot,
            final String table) {
        if (!counted(json.get("next-row-id"))) {
            throw Metadata.malformed("next-row-id", table);
        }
        if (!counted(snapshot.get("first-row-id")) || !counted(snapshot.get("added-rows"))) {
            throw Metadata.malformed("snapshots", table);
        }
    }

    private static boolean counted(final Object value) {
        return value == null || value instanceof Long number && number >= 0;
    }

    /**
     * The entries of the manifest {@code listed} names, from its cache when it holds them, else read (and kept
     * there, with a cache), each read counted ({@link Counters#manifest()}).
     */
    private static Stream<Entry> entries(final Storage storage, final Paths.Home home, final Listed listed,
            final IcebergOptions options) {
        final Supplier<Stream<Entry>> read = () -> {
            Counters.manifest();
            return Manifests.entries(storage, home.opened(listed.location()), options.avro(),
                    listed.manifest().sequence());
        };
        if (listed.cache() == null) {
            return read.get();
        }
        return listed.cache().manifest(listed.location(), listed.manifest().length(), () -> {
            try (var entries = read.get()) {
                return entries.toList();
            }
        }).stream();
    }

    /**
     * An equality delete file of the plan. With no field ids it would build an empty key for every data row and
     * every delete record, matching everything, so it is corrupt; so is an id the schema lacks.
     */
    private static Equality equality(final Location path, final List<Integer> ids, final Map<Integer, String> names,
            final long sequence, final Key part) {
        if (ids == null || ids.isEmpty()) {
            throw Malformed.corrupt("Iceberg equality-delete file " + path + " declares no equality_ids; it must "
                    + "name at least one field (corrupt delete file)");
        }
        final var columns = new ArrayList<String>(ids.size());
        for (final var id : ids) {
            final var name = names.get(id);
            if (name == null) {
                throw Malformed.corrupt("Iceberg equality-delete file " + path + " references field id " + id
                        + ", which is not in the table schema (corrupt delete file)");
            }
            columns.add(name);
        }
        return new Equality(path, ids, columns, sequence, part);
    }

    /**
     * The field ids {@code schema.name-mapping.default} gives top-level column names, or none without one.
     * Tables built from existing files (Spark's {@code migrate}, {@code add_files}) carry it, and
     * pyiceberg keeps a renamed column's old name in it, so a file without ids still reads by identity. An entry
     * that is not an object, or whose {@code field-id} is not a 32-bit integer, is passed over, as are names that are
     * not strings.
     *
     * @param json the metadata
     * @return the field id of each name
     * @throws Malformed CORRUPT when the mapping is not a JSON list
     */
    public static Map<String, Integer> mapping(final Map<String, Object> json) {
        if (!(json.get("properties") instanceof Map<?, ?> properties)
                || !(properties.get("schema.name-mapping.default") instanceof String text)) {
            return Map.of();
        }
        if (!(Malformed.unwrap(JSON.parse(text, true)) instanceof List<?> entries)) {
            throw Malformed.corrupt("Iceberg schema.name-mapping.default is not a JSON list");
        }
        final var mapping = new LinkedHashMap<String, Integer>();
        for (final var item : entries) {
            if (item instanceof Map<?, ?> entry && entry.get("field-id") instanceof Long id && id == id.intValue()
                    && entry.get("names") instanceof List<?> aliases) {
                for (final var name : aliases) {
                    if (name instanceof String alias) {
                        mapping.put(alias, id.intValue());
                    }
                }
            }
        }
        return mapping;
    }

    /**
     * The names of each spec's identity fields over a {@code uuid} column of {@code uuids}, by spec id: the
     * partition values a manifest holds as the Iceberg spec's 16 bytes, or as the text older manifests hold.
     */
    private static Map<Integer, Set<String>> keyed(final Map<String, Object> json, final Set<Integer> uuids,
            final String table) {
        final var keyed = new HashMap<Integer, Set<String>>();
        for (final var spec : Specs.specs(json, table)) {
            final var names = spec.fields().stream().filter(field -> "identity".equals(field.transform())
                    && uuids.contains(field.source())).map(Specs.Declared::name).collect(Collectors.toSet());
            if (!names.isEmpty()) {
                keyed.put(spec.id(), names);
            }
        }
        return keyed;
    }

    /**
     * {@code entry} with each partition value of {@code names}, a {@code uuid}'s, as a UUID: from the Iceberg spec's
     * 16-byte form or the text form older manifests hold, so every reader of partition values (keys, pruning, a
     * mutation's decision) sees core's form.
     *
     * @throws Malformed CORRUPT for a value of another length than 16 bytes, or text that is not a UUID
     */
    private static Entry uuid(final Entry entry, final Set<String> names, final Location manifest) {
        final var file = entry.file();
        if (names.stream().noneMatch(name -> file.partition().get(name) instanceof byte[]
                || file.partition().get(name) instanceof String)) {
            return entry;
        }
        final var partition = new LinkedHashMap<String, Object>(file.partition());
        for (final var name : names) {
            switch (partition.get(name)) {
                case byte[] bytes -> {
                    if (bytes.length != 16) {
                        throw Malformed.corrupt("Iceberg manifest " + manifest + " holds a uuid partition value of "
                                + bytes.length + " bytes in \"" + name + "\", where a uuid is 16");
                    }
                    partition.put(name, Conversions.uuid(bytes));
                }
                case String text -> partition.put(name, Conversions.uuid(text).orElseThrow(() -> Malformed.corrupt(
                        "Iceberg manifest " + manifest + " holds \"" + text + "\" in uuid partition \"" + name
                                + "\", which is not a UUID")));
                case null, default -> {
                }
            }
        }
        final var copy = new Plan.DataFile(file.content(), file.path(), file.format(), partition, file.records(),
                file.size(), file.sizes(), file.values(), file.nulls(), file.nans(), file.lower(), file.upper(),
                file.key(), file.splits(), file.equality(), file.order(), file.referenced(), file.first(),
                file.offset(), file.length());
        return new Entry(entry.status(), entry.snapshot(), entry.sequence(), entry.files(), copy);
    }

    /**
     * A canonical, order-independent key for a file's partition {@code spec} and values,
     * so an equality delete is scoped to the same spec and partition. No values give one key whatever the spec, so
     * the files of unpartitioned specs share it.
     *
     * @param spec      the spec id
     * @param partition the partition values by field name
     * @return the key
     */
    public static Key part(final int spec, final Map<String, Object> partition) {
        if (partition.isEmpty()) {
            return GLOBAL;
        }
        final var parts = new ArrayList<Object>();
        parts.add((long) spec);
        partition.keySet().stream().sorted().forEach(name -> {
            parts.add(name);
            parts.add(partition.get(name));
        });
        return new Key(parts);
    }

    /**
     * The snapshot a read selects and the schema it binds.
     *
     * @param snapshot   the snapshot, or empty for a table with none (an empty plan)
     * @param definition the bound schema's JSON object
     * @param schema     the bound schema, with its field ids
     */
    public record Selection(Optional<Map<String, Object>> snapshot, Map<String, Object> definition, Schema schema) {
    }

    /**
     * A named reference to a snapshot: a branch or a tag.
     *
     * @param snapshot  the snapshot id it names
     * @param type      {@code branch} or {@code tag}
     * @param keep      a branch's {@code min-snapshots-to-keep}, or null
     * @param age       a branch's {@code max-snapshot-age-ms}, or null
     * @param retention the ref's own {@code max-ref-age-ms}, or null
     */
    public record Ref(long snapshot, String type, Integer keep, Long age, Long retention) {
    }

    /**
     * One live data or position delete file of a scan, a light record.
     * A plan of a million files keeps a million of these, so its entry holds only what reading the file needs: its
     * path, format, partition values, record count and size, a delete's {@code referenced_data_file}, its
     * {@code file_path} bounds and a deletion vector's place, and the version 3 {@code first_row_id}; and, in a
     * filtered plan, a data file's statistics of the filtered columns alone, which the check of a file lacking a
     * filtered column needs ({@link Files#live}).
     *
     * @param path     where it is, placed ({@link Paths.Home#place}) and confined as it is opened
     * @param sequence its data sequence number
     * @param part     its partition key ({@link #part})
     * @param spec     the id of the spec it was written under
     * @param entry    its manifest entry, as far as a scan reads it
     * @param manifest the manifest that lists it
     */
    public record File(Location path, long sequence, Key part, int spec, Entry entry, Location manifest) {

        /**
         * The bytes this record holds, about: its light entry's ({@link Plan.DataFile#memory})
         * and its placed path.
         *
         * @return the bytes
         */
        public long size() {
            return entry.file().memory() + path.path().length();
        }
    }

    /**
     * One equality delete file of a scan.
     *
     * @param path     where it is, placed ({@link Paths.Home#place}) and confined as it is opened
     * @param ids      the field ids of its key columns, by which each data file is matched
     * @param columns  those columns' names in the bound schema, for files without ids
     * @param sequence its data sequence number
     * @param part     its partition key ({@link #part})
     */
    public record Equality(Location path, List<Integer> ids, List<String> columns, long sequence, Key part) {

        /**
         * The file, its lists copied.
         *
         * @param path     where it is
         * @param ids      the field ids of its key columns
         * @param columns  those columns' names
         * @param sequence its data sequence number
         * @param part     its partition key
         */
        public Equality {
            ids = List.copyOf(ids);
            columns = List.copyOf(columns);
        }
    }

    /**
     * A resolved scan: the bound schema, the live data files and the delete files to
     * apply to them, with the metadata and snapshot they were resolved from.
     *
     * @param schema     the bound schema, with its field ids
     * @param data       the live data files, in manifest order
     * @param positions  the position delete files
     * @param equalities the equality delete files
     * @param mapping    the field ids {@code schema.name-mapping.default} gives column names ({@link #mapping})
     * @param specs      each partition spec's fields by spec id ({@link Pruning#specs}), for a filtered scan; else none
     * @param metadata   the metadata the scan was resolved from
     * @param snapshot   the snapshot it reads, or null for a table with none
     * @param uuids      the ids of the fields the bound schema declares {@code uuid} ({@link Schemas#uuids}), which core
     *                   holds as STRING and a data file may store as 16 bytes
     * @param nanos      the ids of its nanosecond timestamp fields ({@link Pruning#nanos}), whose bounds count
     *                   nanoseconds
     * @param home       where its paths were placed, and how a file of it is confined as it is opened
     */
    public record Scan(Schema schema, List<File> data, List<File> positions, List<Equality> equalities,
            Map<String, Integer> mapping, Map<Integer, List<Pruning.Part>> specs, IcebergMetadata metadata,
            Map<String, Object> snapshot, Set<Integer> uuids, Set<Integer> nanos, Paths.Home home) {

        /**
         * The scan, its lists and mapping copied.
         *
         * @param schema     the bound schema
         * @param data       the live data files
         * @param positions  the position delete files
         * @param equalities the equality delete files
         * @param mapping    the name mapping
         * @param specs      the specs' fields, for a filtered scan
         * @param metadata   the metadata
         * @param snapshot   the snapshot, or null
         * @param uuids      the ids of the {@code uuid} fields
         * @param nanos      the ids of the nanosecond timestamp fields
         * @param home       where its paths were placed
         */
        public Scan {
            uuids = Set.copyOf(uuids);
            nanos = Set.copyOf(nanos);
            data = List.copyOf(data);
            positions = List.copyOf(positions);
            equalities = List.copyOf(equalities);
            mapping = Map.copyOf(mapping);
            specs = Map.copyOf(specs);
        }
    }

    /**
     * A manifest the list names, and where it is.
     */
    private record Listed(Location location, Manifest manifest, Cache cache) {
    }

    /**
     * The running count of plan records and the bytes of its file records, LIMIT past either cap: a count alone
     * admits a plan of long paths and wide partitions.
     */
    private static final class Count {

        private final Long cap;
        private final long limit;
        private final String table;
        private long total;
        private long bytes;

        Count(final Long cap, final long limit, final String table) {
            this.cap = cap;
            this.limit = limit;
            this.table = table;
        }

        void add() {
            if (cap != null && ++total > cap) {
                throw new Malformed(new ErrorDetails(Kind.LIMIT, "Iceberg scan plan exceeds entries=" + cap
                        + " manifest/data/delete records across the snapshot; the table needs compaction (or pass "
                        + "IcebergOptions.builder().entries(null) to allow it) in " + table));
            }
        }

        /**
         * {@code file}, its bytes charged.
         */
        File charge(final File file) {
            bytes += file.size();
            if (bytes > limit) {
                throw new Malformed(new ErrorDetails(Kind.LIMIT, "Iceberg scan plan holds more than " + limit
                        + " bytes of file records; the table needs compaction in " + table));
            }
            return file;
        }
    }
}
