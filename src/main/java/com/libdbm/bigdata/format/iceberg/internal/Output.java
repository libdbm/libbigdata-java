package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The data files one operation adds under a spec. Each batch {@link #add}
 * takes is split by the spec's transforms, and each part goes to its partition's open Parquet
 * {@link ParquetWriter.Sink}, its statistics accumulated as it passes, so the rows are written as they come and never
 * held whole: peak memory is one row group per open partition. The options' {@code maxPartitions} caps the open
 * files. Failures throw a {@link Malformed}.
 */
public final class Output {

    /**
     * Entropy for snapshot ids, so concurrent writers cannot collide on a clock-seeded generator.
     */
    private static final SecureRandom RANDOM = new SecureRandom();

    private final Storage storage;
    private final Location root;
    private final IcebergOptions options;
    private final Schema schema;
    private final List<Specs.Source> sources;
    private final Specs.Resolved resolved;
    private final String commit = Ids.uuid();
    private final long snapshot = RANDOM.nextLong(1, 1L << 62);
    private final Map<Key, File> open = new LinkedHashMap<>();
    private final List<Location> written = new ArrayList<>();

    /**
     * The output of one operation on the table at {@code root}.
     *
     * @param storage  where the table is
     * @param root     the table's root, absolute
     * @param options  how the data files are written, and the partition cap
     * @param metadata the metadata the spec is resolved against, or null for a new table
     * @param schema   the table schema, each field carrying its id
     * @param sources  the spec's fields, in order; empty when unpartitioned
     * @throws Malformed CORRUPT as {@link Specs#resolve}
     */
    public Output(final Storage storage, final Location root, final IcebergOptions options,
                  final Map<String, Object> metadata, final Schema schema, final List<Specs.Source> sources) {
        this.storage = storage;
        this.root = root;
        this.options = options;
        this.schema = schema;
        this.sources = List.copyOf(sources);
        this.resolved = Specs.resolve(metadata, this.sources, root.toString());
    }

    /**
     * The size of the file at {@code location}, just written.
     *
     * @param storage  where it is
     * @param location the file
     * @return its size
     * @throws Malformed CORRUPT when it is missing, or the storage's failure
     */
    public static long size(final Storage storage, final Location location) {
        return Malformed.unwrap(storage.stat(location)).orElseThrow(() -> Malformed.corrupt("Iceberg staged file "
                + location + " is missing")).size();
    }

    /**
     * The commit's id, which names its files.
     *
     * @return the id
     */
    public String commit() {
        return commit;
    }

    /**
     * The id of the snapshot the files are added by.
     *
     * @return the id
     */
    public long snapshot() {
        return snapshot;
    }

    /**
     * The spec the files are written under, as the commit records it.
     *
     * @return the spec
     */
    public Specs.Resolved resolved() {
        return resolved;
    }

    /**
     * Every file opened so far, for cleanup on failure: the caller removes them, since a closed file is on storage.
     *
     * @return the files
     */
    public List<Location> written() {
        return List.copyOf(written);
    }

    /**
     * The partition values of each file, in {@link #close}'s order.
     *
     * @return the values
     */
    public List<Map<String, Object>> values() {
        return open.values().stream().map(File::values).toList();
    }

    /**
     * Writes {@code rows} (in the table schema) to the files of their partitions. Empty rows open one empty file
     * when the spec is unpartitioned, as the whole-table write always has; a streamed write passes none.
     *
     * @param rows the rows
     * @throws Malformed LIMIT when a partition past the cap would open, or as {@link Specs#split} fails; the sink's
     *                   failure
     */
    public void add(final Table rows) {
        final var stamped = Malformed.unwrap(Table.of("iceberg", rows.columns(), schema));
        for (final var part : Specs.split(stamped, sources, options.maxPartitions())) {
            // Structural, as Table.split keys its parts: values joined as text can collide, and two partitions would
            // then share one file.
            final var key = new Key(sources.stream().map(source -> part.values().get(source.name())).toList());
            var file = open.get(key);
            if (file == null) {
                final var cap = options.maxPartitions();
                if (cap != null && open.size() >= cap) {
                    throw new Malformed(new ErrorDetails(Kind.LIMIT, "this change would write rows to more than "
                            + cap + " partitions of " + root + "; a high-cardinality partition column produces many "
                            + "tiny files"));
                }
                final var path = Malformed.unwrap(Malformed.unwrap(root.child("data")).child("00000-" + open.size()
                        + "-" + commit + ".parquet"));
                written.add(path);
                final var sink = Malformed.unwrap(new ParquetWriter(options.parquet()).open(storage, path, schema));
                file = new File(sink, path, part.values(), new Statistics(schema));
                open.put(key, file);
            }
            final var data = part.table();
            Malformed.unwrap(file.sink().write(data));
            file.statistics().add(data);
            file.rows += data.size();
        }
    }

    /**
     * Closes every file and returns its manifest entry, ADDED by {@link #snapshot}, with its partition values, row
     * count, size and per-column counts and bounds.
     *
     * @return the entries, in the order the files opened
     * @throws Malformed the sink's or the storage's failure
     */
    public List<Entry> close() {
        final var entries = new ArrayList<Entry>(open.size());
        for (final var file : open.values()) {
            Malformed.unwrap(file.sink().close());
            final var partition = new LinkedHashMap<String, Object>();
            for (final var field : resolved.fields()) {
                partition.put(field.name(), file.values().get(field.name()));
            }
            final var counts = file.statistics().counts();
            final var data = new DataFile(Plan.DATA, Paths.reference(file.path()), "PARQUET", partition, file.rows,
                    size(storage, file.path()), null, counts.values(), counts.nulls(), counts.nans(), counts.lower(),
                    counts.upper(), null, null, null, null, null, null, null, null);
            entries.add(new Entry(Plan.ADDED, snapshot, null, null, data));
        }
        return entries;
    }

    /**
     * Abandons every file still open; the caller removes {@link #written}. Never throws.
     */
    public void abort() {
        for (final var file : open.values()) {
            file.sink().abort();
        }
    }

    /**
     * One open data file: its sink, path and partition values, and the statistics and count of its rows so far.
     */
    private static final class File {

        private final ParquetWriter.Sink sink;
        private final Location path;
        private final Map<String, Object> values;
        private final Statistics statistics;
        private long rows;

        private File(final ParquetWriter.Sink sink, final Location path, final Map<String, Object> values,
                     final Statistics statistics) {
            this.sink = sink;
            this.path = path;
            this.values = values;
            this.statistics = statistics;
        }

        private ParquetWriter.Sink sink() {
            return sink;
        }

        private Location path() {
            return path;
        }

        private Map<String, Object> values() {
            return values;
        }

        private Statistics statistics() {
            return statistics;
        }
    }
}
