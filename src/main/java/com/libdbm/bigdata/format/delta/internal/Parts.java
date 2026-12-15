package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Ids;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Partitions;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.TimeForm;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Staging;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * What one statement writes to the table at {@code root}, and how: the state of its output (the version and time, the
 * partition columns, the partitions written so far, which the cap counts across the statement, and every file
 * written, for cleanup) and {@code _writeParts}, which streams tables to one Parquet {@link ParquetWriter.Sink} per
 * open partition. Peak memory is one row group per open partition. Failures throw a {@link Malformed}.
 */
public final class Parts {

    private final Storage storage;
    private final Location root;
    private final ParquetOptions options;
    private final List<String> partitions;
    private final long version;
    private final long now;
    private final Integer cap;
    private final Set<Map<String, String>> seen = new HashSet<>();
    private final List<String> written = new ArrayList<>();

    /**
     * The output of one statement.
     *
     * @param storage    where the table is
     * @param root       the table's root
     * @param options    how the data files are written
     * @param partitions the table's partition columns, in order
     * @param version    the version the files are expected at, for their names
     * @param now        the time of the files' {@code add}s, in milliseconds since the epoch
     * @param cap        the most partitions the statement may write to, or null for no cap
     */
    public Parts(final Storage storage, final Location root, final ParquetOptions options,
            final List<String> partitions, final long version, final long now, final Integer cap) {
        this.storage = storage;
        this.root = root;
        this.options = options;
        this.partitions = List.copyOf(partitions);
        this.version = version;
        this.now = now;
        this.cap = cap;
    }

    /**
     * The place of the partition of {@code values}, of a table of {@code schema} partitioned by {@code partitions}.
     *
     * @param schema     the table's schema, holding each partition column
     * @param partitions the partition columns, in order
     * @param values     each partition column's value
     * @return the place
     */
    public static Place place(final Schema schema, final List<String> partitions, final Map<String, Object> values) {
        final var segments = new ArrayList<String>();
        final var encoded = new ArrayList<String>();
        final var protocol = new LinkedHashMap<String, String>();
        for (final var column : partitions) {
            final var field = schema.field(column).orElseThrow();
            final var value = values.get(column);
            final var scale = field.scale() == null ? 0 : field.scale();
            dated(field.type(), value);
            // The protocol reads an empty partition value as NULL, so an empty string goes where Spark puts it, with
            // the NULLs, under the Hive marker: under `p=` its directory said one thing and the log another.
            final var segment = Partitions.escape(column) + "="
                    + Partitions.encode("".equals(value) ? null : value, field.type(),
                            scale);
            segments.add(segment);
            encoded.add(Files.encode(segment));
            // A NULL is logged as JSON null, as delta-spark logs it; any other value in the protocol's form.
            protocol.put(column, value == null ? null : Partitions.value(value, field.type(), scale));
        }
        return new Place(String.join("/", segments), String.join("/", encoded), protocol);
    }

    /**
     * Refuses a DATE partition value outside years 1 to 9999, which has no {@code yyyy-MM-dd} form a reader parses,
     * so it is refused.
     */
    private static void dated(final DataType type, final Object value) {
        if (type != DataType.DATE || !(value instanceof Instant instant)) {
            return;
        }
        final var day = instant.atOffset(ZoneOffset.UTC);
        if (day.getYear() < 1 || day.getYear() > 9999) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "A partition date must lie in years 1 to 9999: "
                    + day.getYear() + "-" + day.getMonthValue() + "-" + day.getDayOfMonth()));
        }
    }

    /**
     * A new data file's name, {@code part-NNNNN-<uuid>.parquet}.
     *
     * @param version the version it is expected at
     * @return the name
     */
    public static String name(final long version) {
        return "part-" + String.format("%05d", version) + "-" + Ids.uuid() + ".parquet";
    }

    /**
     * {@code table} without the {@code drop} columns: a partition column is stored in the path, not the file.
     *
     * @param table the rows
     * @param drop  the columns to drop
     * @return the table without them
     */
    public static Table drop(final Table table, final List<String> drop) {
        return Malformed.unwrap(table.select(table.schema().names().stream().filter(name -> !drop.contains(name))
                .toList()));
    }

    /**
     * {@code table} (rows at their logical types, as a mutation builds them) in the stored form {@code physical} (the
     * log's schema) records, ready to write. Each {@code TIME} column takes the form its
     * column records.
     *
     * @param table    the rows
     * @param physical the log's schema
     * @return the rows as stored, named {@code delta}
     * @throws Malformed when the rows do not fit the schema
     */
    public static Table stored(final Table table, final Schema physical) {
        return Malformed.unwrap(Table.of("delta", Times.store(table, physical, TimeForm.MICROS).columns(),
                physical));
    }

    /**
     * The size of the data file {@code relative} just written under {@code root}.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param relative the file, relative to the root
     * @return its size
     * @throws Malformed MISSING when it has vanished, or the storage's failure
     */
    public static long size(final Storage storage, final Location root, final String relative) {
        final var location = Malformed.unwrap(root.child(relative));
        return Malformed.unwrap(storage.stat(location)).orElseThrow(() -> new Malformed(
                new ErrorDetails(Kind.MISSING, "Delta data file " + location + " vanished after it was written")))
                .size();
    }

    /**
     * Every file this statement has written, relative to the root, each recorded as it is opened.
     *
     * @return the files
     */
    public List<String> written() {
        return List.copyOf(written);
    }

    /**
     * Writes {@code tables} (each in the table's stored schema) to new data files, one for each partition its rows
     * fall in (one when the table is unpartitioned), each under its partition's directories without its partition
     * columns, accumulating each file's statistics as it goes. A failure, or an exception thrown by the stream,
     * abandons every file this call opened and removes those already written.
     *
     * @param tables the rows; an empty table is skipped
     * @return the files' {@code add}s: none when no row was written
     * @throws Malformed LIMIT when the statement would write to more than the cap's partitions, or the write's
     *                   failure
     */
    public List<Add> write(final Stream<Table> tables) {
        final var open = new LinkedHashMap<Map<String, String>, Output>();
        try {
            for (final var iterator = tables.iterator(); iterator.hasNext();) {
                final var table = iterator.next();
                if (table.size() == 0) {
                    continue;
                }
                final Iterable<Table.Partition> split = partitions.isEmpty()
                        ? List.of(new Table.Partition(Map.of(), table))
                        : Malformed.unwrap(table.split(partitions, cap));
                for (final var part : split) {
                    final var place = place(table.schema(), partitions, part.values());
                    // Files are keyed by the typed values, not the directory: a NULL and the text
                    // __HIVE_DEFAULT_PARTITION__ share a directory name but are different partitions.
                    var file = open.get(place.values());
                    if (file == null) {
                        seen.add(place.values());
                        if (cap != null && seen.size() > cap) {
                            throw new Malformed(new ErrorDetails(Kind.LIMIT, "this change would write rows to more "
                                    + "than " + cap + " partitions of " + root + "; a high-cardinality partition "
                                    + "column produces many tiny files"));
                        }
                        final var name = name(version);
                        final var relative = place.relative(name);
                        final var schema = drop(Table.empty(table.name(), table.schema()), partitions).schema();
                        final var sink = Malformed.unwrap(new ParquetWriter(options).open(storage,
                                Malformed.unwrap(root.child(relative)), schema));
                        file = new Output(sink, new Statistics(), relative, place.logged(name), place.values());
                        open.put(place.values(), file);
                        written.add(relative);
                    }
                    final var data = drop(part.table(), partitions);
                    Malformed.unwrap(file.sink().write(data));
                    file.statistics().add(data);
                }
            }
            // The close (footer and publish) and the stat are inside the guard, so a failure there cannot orphan a
            // file.
            final var adds = new ArrayList<Add>();
            for (final var file : open.values()) {
                Malformed.unwrap(file.sink().close());
                adds.add(new Add(file.logged(), file.values(), size(storage, root, file.relative()), now, true,
                        file.statistics().json(), null));
            }
            return adds;
        } catch (final RuntimeException error) {
            for (final var file : open.values()) {
                file.sink().abort();
                // A file already closed is on storage; the caller's cleanup reports what cannot be removed.
                Staging.discard(storage, List.of(root.child(file.relative()).value()));
            }
            throw error;
        }
    }

    /**
     * Where a partition's files go: its Hive {@code col=value} directories, as on storage and as logged (each segment
     * URL-encoded, since readers URL-decode the logged path), and its values in the protocol's form.
     *
     * @param directory the directories on storage, empty when unpartitioned
     * @param encoded   the directories as logged
     * @param values    each partition column's value, in the protocol's form, null for a NULL
     */
    public record Place(String directory, String encoded, Map<String, String> values) {

        /**
         * The file {@code name} under this place, as on storage.
         *
         * @param name the file's name
         * @return the path relative to the root
         */
        public String relative(final String name) {
            return directory.isEmpty() ? name : directory + "/" + name;
        }

        /**
         * The file {@code name} under this place, as logged.
         *
         * @param name the file's name
         * @return the logged path
         */
        public String logged(final String name) {
            return encoded.isEmpty() ? name : encoded + "/" + name;
        }
    }

    /**
     * One open data file: its sink and statistics, its paths on storage and as logged, and partition values.
     */
    private record Output(ParquetWriter.Sink sink, Statistics statistics, String relative, String logged,
            Map<String, String> values) {
    }
}
