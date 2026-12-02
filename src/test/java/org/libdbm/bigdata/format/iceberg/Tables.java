package org.libdbm.bigdata.format.iceberg;

import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.Field;
import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.core.internal.Columns;
import org.libdbm.bigdata.format.avro.AvroOptions;
import org.libdbm.bigdata.format.iceberg.internal.Listing;
import org.libdbm.bigdata.format.iceberg.internal.Manifests;
import org.libdbm.bigdata.format.iceberg.internal.Plan;
import org.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import org.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import org.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import org.libdbm.bigdata.format.parquet.ParquetOptions;
import org.libdbm.bigdata.format.parquet.ParquetWriter;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.util.JSON;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Edits a local Iceberg table as another engine would, by publishing its
 * next metadata version ({@code respec}, {@code properties}, {@code equality}), and copies a fixture table
 * ({@code clone}).
 */
public final class Tables {

    private static final AvroOptions AVRO = AvroOptions.defaults();

    private Tables() {
    }

    /**
     * The version the Iceberg metadata file {@code name} records, or null when it is not a metadata file.
     */
    static Long version(final String name) {
        final var match = Listing.NAME.matcher(name);
        if (!match.matches()) {
            return null;
        }
        return Long.parseLong(match.group(1) != null ? match.group(1) : match.group(2));
    }

    /**
     * The highest-versioned metadata file of the local Iceberg table at {@code root}.
     */
    static Path latest(final Path root) {
        try (Stream<Path> files = Files.list(root.resolve("metadata"))) {
            return files.filter(Files::isRegularFile).filter(file -> version(file.getFileName().toString()) != null)
                    .reduce((a, b) -> version(a.getFileName().toString()) >= version(b.getFileName().toString())
                            ? a : b)
                    .orElseThrow();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Where the next metadata version of the local table at {@code root} is published, in the {@code v<n>} form.
     */
    static Path next(final Path root) {
        return root.resolve("metadata/v" + (version(latest(root).getFileName().toString()) + 1) + ".metadata.json");
    }

    /**
     * The current metadata of the local table at {@code root}, as a mutable map.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> metadata(final Path root) {
        try {
            return new LinkedHashMap<>((Map<String, Object>) ok(JSON.parse(Files.readString(latest(root)), true)));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Rewrites the newest metadata file of the local table at {@code root} in place, as {@code edit} changes a
     * mutable copy of it, for tests that edit {@code metadata.json} directly.
     */
    static void patch(final Path root, final Consumer<Map<String, Object>> edit) {
        final var metadata = metadata(root);
        edit.accept(metadata);
        try {
            Files.writeString(latest(root), JSON.write(metadata));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static void publish(final Path root, final Map<String, Object> metadata) {
        try {
            Files.writeString(next(root), JSON.write(metadata));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The item of the list {@code key} whose {@code id} is the metadata's {@code current}.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> find(final Map<String, Object> metadata, final String key, final String id,
                                            final String current) {
        return ((List<Map<String, Object>>) metadata.get(key)).stream()
                .filter(item -> item.get(id).equals(metadata.get(current))).findFirst().orElseThrow();
    }

    /**
     * Each top-level field id of the current schema, by name.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Long> ids(final Map<String, Object> metadata) {
        final var ids = new LinkedHashMap<String, Long>();
        for (final var field : (List<Map<String, Object>>) find(metadata, "schemas", "schema-id", "current-schema-id")
                .get("fields")) {
            ids.put((String) field.get("name"), (Long) field.get("id"));
        }
        return ids;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> specs(final Map<String, Object> metadata) {
        return new ArrayList<>((List<Map<String, Object>>) metadata.get("partition-specs"));
    }

    /**
     * Gives the local table at {@code root} a new default partition spec of {@code fields} ({@code column},
     * {@code transform}, {@code name} each), as another engine's {@code ALTER TABLE ... ADD PARTITION FIELD} would.
     */
    static void respec(final Path root, final List<List<String>> fields) {
        final var metadata = metadata(root);
        final var ids = ids(metadata);
        final var specs = specs(metadata);
        final var id = specs.stream().mapToLong(spec -> (Long) spec.get("spec-id")).max().orElseThrow() + 1;
        var last = metadata.get("last-partition-id") instanceof Long value ? value : 999L;
        final var entries = new ArrayList<Map<String, Object>>();
        for (final var field : fields) {
            last++;
            entries.add(Map.of("source-id", ids.get(field.getFirst()), "field-id", last, "transform", field.get(1),
                    "name", field.get(2)));
        }
        specs.add(Map.of("spec-id", id, "fields", entries));
        metadata.put("partition-specs", specs);
        metadata.put("default-spec-id", id);
        metadata.put("last-partition-id", last);
        publish(root, metadata);
    }

    /**
     * Sets the table properties {@code values} of the local table at {@code root}, as {@code SET TBLPROPERTIES}.
     */
    @SuppressWarnings("unchecked")
    public static void properties(final Path root, final Map<String, String> values) {
        final var metadata = metadata(root);
        final var properties = new LinkedHashMap<String, Object>();
        if (metadata.get("properties") instanceof Map<?, ?> existing) {
            properties.putAll((Map<String, Object>) existing);
        }
        properties.putAll(values);
        metadata.put("properties", properties);
        publish(root, metadata);
    }

    /**
     * Adds an equality delete of the INT64 {@code values} of {@code column} to the local table at {@code root}, as
     * an engine that writes them (Flink) would: a delete file, a delete manifest under an unpartitioned spec (added
     * when the table has none, without changing its default), and a new snapshot. An equality delete under an
     * unpartitioned spec applies table-wide.
     */
    static void equality(final Path root, final String column, final List<Long> values) {
        equality(root, Field.of(column, DataType.INT64, false), values);
    }

    /**
     * Adds an equality delete of {@code values} of the column {@code field} names, written as {@code field} (its type
     * and metadata), as {@link #equality(Path, String, List)} adds one.
     */
    @SuppressWarnings("unchecked")
    static void equality(final Path root, final Field field, final List<?> values) {
        final var column = field.name();
        final var storage = new LocalStorage();
        final var metadata = metadata(root);
        final var id = ids(metadata).get(column).intValue();
        final var specs = specs(metadata);
        var open = specs.stream().filter(spec -> ((List<?>) spec.get("fields")).isEmpty())
                .map(spec -> (Long) spec.get("spec-id")).findFirst().orElse(null);
        if (open == null) {
            open = specs.stream().mapToLong(spec -> (Long) spec.get("spec-id")).max().orElseThrow() + 1;
            specs.add(Map.of("spec-id", open, "fields", List.of()));
        }
        final var tag = System.nanoTime();
        final var file = Location.file(root.resolve("data/equality-" + tag + ".parquet").toString());
        final var table = ok(Table.of("deletes", List.of(ok(Columns.values(column, field.type(), values))),
                new Schema(List.of(field.withId(id)))));
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, file, table));
        final var sequence = (metadata.get("last-sequence-number") instanceof Long last ? last : 0L) + 1;
        final var snapshot = (Long) metadata.get("current-snapshot-id") + 1;
        final var manifest = Location.file(root.resolve("metadata/equality-" + tag + "-m0.avro").toString());
        final var delete = new DataFile(Plan.EQUALITY, file.toString(), "PARQUET", Map.of(), values.size(),
                size(file), null, null, null, null, null, null, null, null, List.of(id), null, null, null, null, null);
        Manifests.write(storage, manifest, AVRO, List.of(), false,
                List.of(new Entry(Plan.ADDED, snapshot, null, null, delete)));
        final var parent = find(metadata, "snapshots", "snapshot-id", "current-snapshot-id");
        // A table another engine wrote names its files by absolute path, which may be gone: re-root a missing one
        // under the root, as readers do.
        final var named = URI.create((String) parent.get("manifest-list")).getPath();
        final var listed = Files.exists(Path.of(named)) ? named
                : root.resolve("metadata/" + named.substring(named.lastIndexOf("/metadata/") + 10)).toString();
        final List<Manifest> prior;
        try (var records = Manifests.list(storage, Location.file(listed), AVRO)) {
            prior = new ArrayList<>(records.toList());
        }
        final var first = prior.getFirst();
        prior.add(new Manifest(manifest.toString(), size(manifest), open.intValue(), 1, sequence, sequence,
                snapshot, 1, 0, 0, (long) values.size(), 0L, 0L, null, null, first.first()));
        final var list = Location.file(root.resolve("metadata/snap-" + snapshot + "-equality-" + tag + ".avro")
                .toString());
        Manifests.write(storage, list, AVRO, prior);
        final var snapshots = new ArrayList<>((List<Map<String, Object>>) metadata.get("snapshots"));
        final var added = new LinkedHashMap<>(parent);
        added.put("snapshot-id", snapshot);
        added.put("parent-snapshot-id", parent.get("snapshot-id"));
        added.put("sequence-number", sequence);
        added.put("manifest-list", list.toString());
        added.put("summary", Map.of("operation", "delete"));
        snapshots.add(added);
        metadata.put("partition-specs", specs);
        metadata.put("last-sequence-number", sequence);
        metadata.put("current-snapshot-id", snapshot);
        metadata.put("snapshots", snapshots);
        metadata.put("refs", Map.of("main", Map.of("snapshot-id", snapshot, "type", "branch")));
        publish(root, metadata);
    }

    /**
     * Adds a snapshot to the local table at {@code root} listing its current manifests and one more, of
     * {@code files} added at sequence number 999 under the unpartitioned spec 0, of {@code content} ({@link Plan#DATA}
     * or {@link Plan#POSITION} for deletes), the new manifest at {@code last-sequence-number} plus 1000.
     */
    @SuppressWarnings("unchecked")
    static void manifest(final Path root, final List<DataFile> files, final int content) {
        final var storage = new LocalStorage();
        final var metadata = metadata(root);
        final var snapshots = new ArrayList<>((List<Map<String, Object>>) metadata.get("snapshots"));
        final var last = snapshots.getLast();
        final List<Manifest> prior;
        try (var records = Manifests.list(storage, Location.file(URI.create((String) last.get("manifest-list"))
                .getPath()), AVRO)) {
            prior = new ArrayList<>(records.toList());
        }
        final var manifest = Location.file(root.resolve("metadata/extra-m0.avro").toString());
        Manifests.write(storage, manifest, AVRO, List.of(), false,
                files.stream().map(file -> new Entry(Plan.ADDED, 1L, 999L, 999L, file)).toList());
        final var sequence = (metadata.get("last-sequence-number") instanceof Long value ? value : 0L) + 1000;
        final var first = prior.getFirst();
        prior.add(new Manifest(manifest.toString(), size(manifest), 0, content, sequence, sequence, first.snapshot(),
                first.added(), first.existing(), first.deleted(), first.rows(), first.kept(), first.removed(), null,
                first.key(), first.first()));
        final var list = Location.file(root.resolve("metadata/snap-extra.avro").toString());
        Manifests.write(storage, list, AVRO, prior);
        final var snapshot = (Long) last.get("snapshot-id") + 1;
        final var added = new LinkedHashMap<>(last);
        added.put("snapshot-id", snapshot);
        added.put("sequence-number", sequence);
        added.put("manifest-list", list.toString());
        snapshots.add(added);
        metadata.put("snapshots", snapshots);
        metadata.put("current-snapshot-id", snapshot);
        metadata.put("last-sequence-number", sequence);
        metadata.put("refs", Map.of("main", Map.of("snapshot-id", snapshot, "type", "branch")));
        publish(root, metadata);
    }

    /**
     * Adds an append snapshot to the local table at {@code root} whose manifest list keeps its newest manifest and
     * merges every other into one, each entry EXISTING with its numbers written out, as Spark's merging append does.
     */
    @SuppressWarnings("unchecked")
    static void merge(final Path root) {
        final var storage = new LocalStorage();
        final var metadata = metadata(root);
        final var parent = find(metadata, "snapshots", "snapshot-id", "current-snapshot-id");
        final List<Manifest> listed;
        try (var records = Manifests.list(storage, Location.file(URI.create((String) parent.get("manifest-list"))
                .getPath()), AVRO)) {
            listed = records.toList();
        }
        final var sequence = (Long) metadata.get("last-sequence-number") + 1;
        final var snapshot = (Long) parent.get("snapshot-id") + 1;
        final var entries = new ArrayList<Entry>();
        var rows = 0L;
        for (final var record : listed.subList(1, listed.size())) {
            try (var stream = Manifests.entries(storage, Location.file(URI.create(record.path()).getPath()), AVRO,
                    record.sequence())) {
                for (final var entry : stream.toList()) {
                    entries.add(new Entry(Plan.EXISTING, entry.snapshot() != null ? entry.snapshot()
                            : record.snapshot(), entry.sequence(), entry.files(), entry.file()));
                    rows += entry.file().records();
                }
            }
        }
        final var merged = Location.file(root.resolve("metadata/spark-merged-" + snapshot + ".avro").toString());
        Manifests.write(storage, merged, AVRO, List.of(), false, entries);
        final var list = Location.file(root.resolve("metadata/snap-" + snapshot + "-spark.avro").toString());
        Manifests.write(storage, list, AVRO, List.of(listed.getFirst(), new Manifest(merged.toString(),
                size(merged), 0, Plan.DATA, sequence, 1L, snapshot, 0, entries.size(), 0, 0L, rows, 0L, null, null,
                null)));
        final var added = new LinkedHashMap<>(parent);
        added.put("snapshot-id", snapshot);
        added.put("parent-snapshot-id", parent.get("snapshot-id"));
        added.put("sequence-number", sequence);
        added.put("manifest-list", list.toString());
        added.put("summary", Map.of("operation", "append"));
        final var snapshots = new ArrayList<>((List<Map<String, Object>>) metadata.get("snapshots"));
        snapshots.add(added);
        metadata.put("snapshots", snapshots);
        metadata.put("current-snapshot-id", snapshot);
        metadata.put("last-sequence-number", sequence);
        metadata.put("refs", Map.of("main", Map.of("snapshot-id", snapshot, "type", "branch")));
        publish(root, metadata);
    }

    /**
     * The {@code content} file of {@code format} and {@code records} rows at {@code location}, an equality delete
     * naming field id 1.
     */
    static DataFile file(final Location location, final int content, final String format, final long records) {
        return new DataFile(content, location.toString(), format, Map.of(), records, size(location), null, null,
                null, null, null, null, null, null, content == Plan.EQUALITY ? List.of(1) : null, null, null, null,
                null, null);
    }

    private static long size(final Location location) {
        try {
            return Files.size(Path.of(location.path()));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Copies the directory {@code from} to {@code to}, recursively.
     */
    static void clone(final Path from, final Path to) {
        try (Stream<Path> paths = Files.walk(from)) {
            for (final var path : paths.toList()) {
                final var target = to.resolve(from.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(path, target);
                }
            }
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }
}
