package org.libdbm.bigdata.format.iceberg.internal;

import org.libdbm.bigdata.core.Conversions;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.core.internal.Ids;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.format.avro.AvroReader;
import org.libdbm.bigdata.format.avro.AvroWriter;
import org.libdbm.bigdata.format.iceberg.IcebergOptions;
import org.libdbm.bigdata.format.iceberg.internal.Plan.Manifest;
import org.libdbm.bigdata.format.iceberg.internal.Plan.Summary;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;

import java.util.*;

/**
 * Manifest merging on append. Past
 * {@code commit.manifest.min-count-to-merge} (100) small data manifests of one partition spec, an append packs them,
 * in list order, into manifests of at most {@code commit.manifest.target-size-bytes} (8 MiB) of source, each written
 * with the schema its sources share; {@code commit.manifest-merge.enabled} {@code false} turns it off. The manifests
 * replaced stay for the snapshots that name them, until expiry.
 */
public final class Merges {

    /**
     * The default {@code commit.manifest.min-count-to-merge}.
     */
    private static final long COUNT = 100;

    /**
     * The default {@code commit.manifest.target-size-bytes}.
     */
    private static final long TARGET = 8 << 20;

    private Merges() {
    }

    /**
     * {@code prior}, the manifest-list records an append over {@code previous} carries, with the small data
     * manifests of each partition spec merged as the table's properties say; a merged manifest's record comes after
     * the records left, and its file is added to {@code written}.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param options  the Avro codec and caps, and whether paths may leave the root
     * @param previous the metadata the commit builds on
     * @param schema   its current schema, each top-level field carrying its id
     * @param prior    the manifest-list records of its current snapshot, in order
     * @param snapshot the committing snapshot's id
     * @param sequence the committing snapshot's sequence number
     * @param written  the files written, for the cleanup
     * @return the records to list
     * @throws Malformed the storage's failure, or as {@link Manifests#decoded} fails
     */
    public static List<Manifest> merge(final Storage storage, final Location root, final IcebergOptions options,
                                       final Map<String, Object> previous, final Schema schema, final List<Manifest> prior, final long snapshot,
                                       final long sequence, final List<Location> written) {
        if ("false".equals(property(previous, "commit.manifest-merge.enabled"))) {
            return prior;
        }
        final var count = Conversions.integral(property(previous, "commit.manifest.min-count-to-merge"))
                .orElse(COUNT);
        final var target = Conversions.integral(property(previous, "commit.manifest.target-size-bytes"))
                .orElse(TARGET);
        final var small = new LinkedHashMap<Integer, List<Manifest>>();
        for (final var record : prior) {
            if (record.content() == Plan.DATA && record.length() < target) {
                small.computeIfAbsent(record.spec(), spec -> new ArrayList<>()).add(record);
            }
        }
        final var out = new ArrayList<>(prior);
        for (final var group : small.entrySet()) {
            final var records = group.getValue();
            if (records.size() < count || count < 2) {
                continue;
            }
            // Packed in order, each bin at most the target size.
            final var bins = new ArrayList<List<Manifest>>();
            bins.add(new ArrayList<>());
            var size = 0L;
            for (final var record : records) {
                if (!bins.getLast().isEmpty() && size + record.length() > target) {
                    bins.add(new ArrayList<>());
                    size = 0;
                }
                bins.getLast().add(record);
                size += record.length();
            }
            for (final var bin : bins) {
                if (bin.size() < 2) {
                    continue;
                }
                final var record = manifest(storage, root, options, previous, schema, group.getKey(), bin, snapshot,
                        sequence, written);
                if (record == null) {
                    continue;
                }
                final var merged = new HashSet<>(bin);
                out.removeIf(merged::contains);
                out.add(record);
            }
        }
        return out;
    }

    /**
     * The text of the table property {@code key}.
     */
    private static String property(final Map<String, Object> json, final String key) {
        return String.valueOf(json.get("properties") instanceof Map<?, ?> properties ? properties.get(key) : null);
    }

    /**
     * One manifest of the live entries of the manifests {@code bin} lists, of the spec {@code spec}, and its record,
     * or null when they were written with different schemas. Each entry becomes EXISTING,
     * with the snapshot and sequence numbers it inherited written out, as it cannot inherit them from the new
     * manifest; every other field is kept as read.
     */
    private static Manifest manifest(final Storage storage, final Location root, final IcebergOptions options,
                                     final Map<String, Object> previous, final Schema schema, final int spec, final List<Manifest> bin,
                                     final long snapshot, final long sequence, final List<Location> written) {
        final var paths = new ArrayList<Location>(bin.size());
        final var schemas = new HashSet<String>();
        for (final var record : bin) {
            final var path = Paths.confined(storage, root, record.path(), options.external());
            paths.add(path);
            schemas.add(Malformed.unwrap(new AvroReader(options.avro()).text(storage, path)));
        }
        if (schemas.size() != 1) {
            return null;
        }
        final var records = new ArrayList<Map<String, Object>>();
        final var values = new ArrayList<Map<String, Object>>();
        var rows = 0L;
        Long least = null;
        for (var index = 0; index < paths.size(); index++) {
            final long inherited = bin.get(index).sequence();
            final long added = bin.get(index).snapshot();
            try (var stream = Manifests.decoded(storage, paths.get(index), options.avro(), inherited)) {
                for (final var iterator = stream.iterator(); iterator.hasNext(); ) {
                    final var decoded = iterator.next();
                    final var entry = decoded.entry();
                    if (entry.status() == Plan.DELETED) {
                        continue;
                    }
                    final var record = new LinkedHashMap<>(decoded.record());
                    final var number = record.get("sequence_number") instanceof Number recorded
                            ? recorded.longValue() : inherited;
                    record.put("status", Plan.EXISTING);
                    record.put("snapshot_id", or(record.get("snapshot_id"), added));
                    record.put("sequence_number", number);
                    record.put("file_sequence_number", or(record.get("file_sequence_number"), inherited));
                    records.add(record);
                    values.add(entry.file().partition());
                    rows += entry.file().records();
                    least = least == null ? number : Math.min(least, number);
                }
            }
        }
        final var location = Malformed.unwrap(Malformed.unwrap(root.child("metadata")).child(Ids.token() + "-merged-"
                + snapshot + ".avro"));
        written.add(location);
        Malformed.unwrap(new AvroWriter(options.avro()).write(storage, location, schemas.iterator().next(), records));
        return new Manifest(Paths.reference(location), Output.size(storage, location), spec, Plan.DATA, sequence,
                least == null ? sequence : least, snapshot, 0, records.size(), 0, 0L, rows, 0L,
                summaries(previous, schema, spec, values, root.toString()), null, null);
    }

    private static Object or(final Object value, final long absent) {
        return value == null ? absent : value;
    }

    /**
     * The manifest list's summaries of the partition {@code values} of a manifest's entries, one per field of the
     * spec {@code spec}, null when a field's type is not known here.
     */
    private static List<Summary> summaries(final Map<String, Object> previous, final Schema schema, final int spec,
                                           final List<Map<String, Object>> values, final String table) {
        final List<Specs.Partition> fields;
        try {
            fields = Rewrites.fields(previous, schema, spec, table);
        } catch (final Malformed error) {
            if (error.details().kind() == Kind.UNSUPPORTED) {
                return null;
            }
            throw error;
        }
        return fields.stream().map(field -> Statistics.summary(field, values.stream()
                .map(value -> value.get(field.name())).toList())).toList();
    }
}
