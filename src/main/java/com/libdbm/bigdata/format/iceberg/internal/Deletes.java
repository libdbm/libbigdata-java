package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Key;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.iceberg.internal.Planner.Equality;
import com.libdbm.bigdata.format.iceberg.internal.Planner.File;
import com.libdbm.bigdata.format.iceberg.internal.Planner.Scan;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A scan's delete indexes. The position deletes are one {@link Roaring} bitmap per data file and
 * delete file (or version 3 deletion vector, {@link Puffin}), tagged with its data sequence number; the equality
 * deletes are key sets by partition.
 * Both stay resident for the whole scan, so they share one byte budget ({@link IcebergOptions#budget}), and the
 * equality keys count against {@link IcebergOptions#entries} too. {@link #of} gives the deletes that apply to one
 * data file. Failures throw a {@link Malformed}.
 */
public final class Deletes {

    /**
     * The indexes of a scan with no delete files.
     */
    public static final Deletes NONE = new Deletes(Map.of(), Map.of());

    private static final ScanOptions WHOLE = new ScanOptions(null, null, null, null, null);

    /**
     * The partition key of a file under an unpartitioned spec ({@link Planner#part}).
     */
    private static final Key GLOBAL = Planner.part(0, Map.of());

    private final Map<Location, List<Position>> positions;
    private final Map<Key, List<Keys>> equalities;

    private Deletes(final Map<Location, List<Position>> positions, final Map<Key, List<Keys>> equalities) {
        this.positions = positions;
        this.equalities = equalities;
    }

    /**
     * The key of row {@code index} of {@code columns}, a null column giving NULL, under the Iceberg spec's
     * equality, under which a NULL delete value matches a NULL row value; {@link Key} compares NULL equal to NULL.
     * An equality delete records which rows a writer deleted, so it is not a SQL comparison, where NULL equals
     * nothing. A {@code uuid} column's value is compared as a UUID, whichever form a file stores it in (the Iceberg
     * spec's 16 bytes, or text), so a key of one form matches a value of the other.
     */
    private static Key key(final List<Column> columns, final List<Boolean> uuids, final int index) {
        final var parts = new ArrayList<Object>(columns.size());
        for (var j = 0; j < columns.size(); j++) {
            final var value = columns.get(j) == null ? null : columns.get(j).value(index);
            parts.add(uuids.get(j) ? uuid(value) : value);
        }
        return new Key(parts);
    }

    /**
     * A {@code uuid} value as a UUID: 16 bytes or text converted; NULL, a UUID and text that is not a UUID kept.
     */
    private static Object uuid(final Object value) {
        return switch (value) {
            case byte[] bytes when bytes.length == 16 -> Conversions.uuid(bytes);
            case String text -> Conversions.uuid(text).<Object>map(uuid -> uuid).orElse(text);
            case null, default -> value;
        };
    }

    /**
     * The delete indexes of {@code scan}. Each position delete file is streamed a batch at
     * a time into one bitmap per data file it names (its {@code file_path} placed as every path of the scan is,
     * {@link Paths.Home#place}), and each equality delete file into a key set, its columns resolved by field id. The
     * position and equality deletes are charged to one budget, as they stay resident together.
     *
     * @param storage where the table is
     * @param scan    the scan
     * @param options the budget, the key cap, how files are read and whether paths may leave the root
     * @return the indexes
     * @throws Malformed LIMIT past {@code budget}, naming {@code deleteBudgetBytes}, or past {@code entries} keys,
     *                   naming {@code maxPlanEntries}; CORRUPT for a position delete row without a path or position, or an
     *                   equality delete file lacking a declared column; or as the reads and {@link Paths.Home} fail
     */
    public static Deletes index(final Storage storage, final Scan scan, final IcebergOptions options) {
        if (scan.positions().isEmpty() && scan.equalities().isEmpty()) {
            return NONE;
        }
        final var budget = new Budget(options.budget());
        final var positions = positions(storage, scan.home(), scan.positions(), options, budget);
        // Indexed by partition once, so each data file consults only its own partition's deletes, not every one.
        final var equalities = new HashMap<Key, List<Keys>>();
        for (final var keys : equalities(storage, scan.home(), scan.equalities(), scan.mapping(), scan.uuids(),
                options, budget)) {
            equalities.computeIfAbsent(keys.part(), part -> new ArrayList<>()).add(keys);
        }
        return new Deletes(positions, equalities);
    }

    /**
     * Each position delete file's bitmaps by the data file they name.
     */
    private static Map<Location, List<Position>> positions(final Storage storage, final Paths.Home home,
            final List<File> files, final IcebergOptions options, final Budget budget) {
        final var out = new HashMap<Location, List<Position>>();
        // Resolution is cached by recorded path: a delete file holds a row per deleted row, naming few data files.
        final var resolved = new HashMap<String, Location>();
        // The bytes of finished files, so a batch charges only its own file's growth.
        var committed = 0L;
        var previous = 0L;
        for (final var file : files) {
            if (file.entry().file().format().equalsIgnoreCase("PUFFIN")) {
                // A version 3 deletion vector: one bitmap, for the data file it references.
                final var vector = vector(storage, home, file, resolved);
                budget.charge(vector.bitmap().sizeInBytes());
                out.computeIfAbsent(vector.target(), location -> new ArrayList<>())
                        .add(new Position(vector.bitmap(), file.sequence()));
                committed += vector.bitmap().sizeInBytes();
                previous = committed;
                continue;
            }
            final var bitmaps = new LinkedHashMap<Location, Roaring>();
            try (var batches = Reader.batches(storage, home.opened(file.path()), null, options.parquet(),
                    Integer.MAX_VALUE, WHOLE)) {
                for (final var iterator = batches.iterator(); iterator.hasNext();) {
                    final var batch = Malformed.unwrap(iterator.next());
                    final var paths = Malformed.unwrap(batch.column("file_path")).orElse(null);
                    final var offsets = Malformed.unwrap(batch.column("pos")).orElse(null);
                    for (var i = 0; i < batch.size(); i++) {
                        // A delete row with a missing or NULL path or position is corrupt.
                        if (paths == null || offsets == null || !(paths.value(i) instanceof String raw)
                                || !(offsets.value(i) instanceof Number pos)) {
                            throw Malformed.corrupt("Iceberg position-delete file " + file.path() + " has a row "
                                    + "without a file_path and pos (corrupt delete file)");
                        }
                        final var target = resolved.computeIfAbsent(raw, home::place);
                        bitmaps.computeIfAbsent(target, location -> new Roaring()).add(pos.longValue());
                    }
                    final var pending = size(bitmaps.values());
                    budget.charge(committed + pending - previous);
                    previous = committed + pending;
                }
            }
            for (final var entry : bitmaps.entrySet()) {
                out.computeIfAbsent(entry.getKey(), location -> new ArrayList<>())
                        .add(new Position(entry.getValue(), file.sequence()));
            }
            committed += size(bitmaps.values());
            previous = committed;
        }
        return out;
    }

    /**
     * The deletion vector of {@code file}, a Puffin blob placed by its entry's {@code content_offset} and
     * {@code content_size_in_bytes}, holding {@code record_count} positions of its {@code referenced_data_file}.
     */
    private static Vector vector(final Storage storage, final Paths.Home home, final File file,
            final Map<String, Location> resolved) {
        final var entry = file.entry().file();
        if (entry.referenced() == null || entry.offset() == null || entry.length() == null) {
            throw Malformed.corrupt("Iceberg deletion vector " + file.path() + " lacks its referenced_data_file, "
                    + "content_offset or content_size_in_bytes (corrupt manifest)");
        }
        final var target = resolved.computeIfAbsent(entry.referenced(), home::place);
        return new Vector(target, Puffin.vector(storage, home.opened(file.path()), entry.offset(), entry.length(),
                entry.records()));
    }

    private static long size(final Iterable<Roaring> bitmaps) {
        var total = 0L;
        for (final var bitmap : bitmaps) {
            total += bitmap.sizeInBytes();
        }
        return total;
    }

    /**
     * Each equality delete file's key set.
     */
    private static List<Keys> equalities(final Storage storage, final Paths.Home home, final List<Equality> files,
            final Map<String, Integer> mapping, final Set<Integer> uuids, final IcebergOptions options,
            final Budget budget) {
        final var out = new ArrayList<Keys>(files.size());
        // The cap bounds the keys resident across every delete file, since every set stays live for the scan.
        var total = 0L;
        final var cap = options.entries();
        for (final var file : files) {
            final var flags = file.ids().stream().map(uuids::contains).toList();
            final var keys = new HashSet<Key>();
            try (var batches = Reader.batches(storage, home.opened(file.path()), null, options.parquet(),
                    Integer.MAX_VALUE, WHOLE)) {
                for (final var iterator = batches.iterator(); iterator.hasNext();) {
                    final var batch = Files.mapped(Malformed.unwrap(iterator.next()), mapping);
                    // A delete file written before a rename carries the old name, so its columns resolve by field
                    // id; one lacking a declared column is corrupt, since a NULL key would match NULL rows.
                    final var columns = new ArrayList<Column>(file.ids().size());
                    for (var j = 0; j < file.ids().size(); j++) {
                        final var id = file.ids().get(j);
                        final var name = file.columns().get(j);
                        columns.add(Files.field(batch, id, name).orElseThrow(() -> Malformed.corrupt(
                                "Iceberg equality-delete file " + file.path() + " does not contain its declared "
                                        + "equality field id " + id + " (\"" + name + "\"): corrupt delete file")));
                    }
                    for (var i = 0; i < batch.size(); i++) {
                        final var key = key(columns, flags, i);
                        if (keys.add(key)) {
                            total++;
                            budget.charge(key.bytes());
                        }
                        if (cap != null && total > cap) {
                            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Iceberg equality-delete key set "
                                    + "exceeds entries=" + cap + " keys across all delete files; pass "
                                    + "IcebergOptions.builder().entries(null) to allow it or compact the table"));
                        }
                    }
                }
            }
            out.add(new Keys(file.ids(), file.columns(), flags, keys, file.sequence(), file.part()));
        }
        return out;
    }

    /**
     * The deletes that apply to {@code file}, one of the scan's data files: the position deletes naming it whose
     * data sequence number is at least the file's (a delete never removes rows from a newer file at the same path),
     * and the equality deletes of a later sequence number (a row re-inserted after a delete survives) in the same
     * spec and partition, or under an unpartitioned spec, which apply table-wide. Equality deletes of one field-id
     * signature are merged into one key set, so each row is probed once per signature, not once per delete file.
     *
     * @param file the data file
     * @return the deletes
     */
    public Applied of(final File file) {
        final var bitmaps = new ArrayList<Roaring>();
        for (final var position : positions.getOrDefault(file.path(), List.of())) {
            if (position.sequence() >= file.sequence()) {
                bitmaps.add(position.positions());
            }
        }
        final var applicable = new ArrayList<Keys>();
        final var candidates = new ArrayList<>(equalities.getOrDefault(file.part(), List.of()));
        if (!file.part().equals(GLOBAL)) {
            candidates.addAll(equalities.getOrDefault(GLOBAL, List.of()));
        }
        for (final var candidate : candidates) {
            if (file.sequence() < candidate.sequence()) {
                applicable.add(candidate);
            }
        }
        final var signatures = new LinkedHashMap<List<Object>, List<Keys>>();
        for (final var keys : applicable) {
            signatures.computeIfAbsent(List.of(keys.ids(), keys.columns()), signature -> new ArrayList<>()).add(keys);
        }
        final var groups = new ArrayList<Group>(signatures.size());
        for (final var entry : signatures.values()) {
            final var first = entry.getFirst();
            // A lone file's set is used as is; only two or more of one signature are merged.
            Set<Key> keys = first.keys();
            if (entry.size() > 1) {
                keys = new HashSet<>();
                for (final var delete : entry) {
                    keys.addAll(delete.keys());
                }
            }
            groups.add(new Group(first.ids(), first.columns(), first.uuids(), keys));
        }
        return new Applied(bitmaps, groups);
    }

    /**
     * The rows one position delete file removes from one data file.
     *
     * @param positions the deleted row positions
     * @param sequence  the delete file's data sequence number
     */
    public record Position(Roaring positions, long sequence) {
    }

    /**
     * One equality delete file's keys, with what scopes them.
     */
    private record Keys(List<Integer> ids, List<String> columns, List<Boolean> uuids, Set<Key> keys, long sequence,
            Key part) {
    }

    /**
     * The keys of the equality deletes of one field-id signature that apply to a data file.
     *
     * @param ids     the field ids of the key columns
     * @param columns those columns' names in the bound schema, for files without ids
     * @param uuids   whether each key column is declared {@code uuid}, its values compared as their text
     * @param keys    the deleted keys
     */
    public record Group(List<Integer> ids, List<String> columns, List<Boolean> uuids, Set<Key> keys) {
    }

    /**
     * The deletes that apply to one data file.
     *
     * @param bitmaps the position bitmaps
     * @param groups  the equality key sets, one per field-id signature
     */
    public record Applied(List<Roaring> bitmaps, List<Group> groups) {

        /**
         * The deletes, their lists copied.
         *
         * @param bitmaps the position bitmaps
         * @param groups  the equality key sets
         */
        public Applied {
            bitmaps = List.copyOf(bitmaps);
            groups = List.copyOf(groups);
        }

        /**
         * Whether no delete applies.
         *
         * @return true when there is neither a bitmap nor a key set
         */
        public boolean none() {
            return bitmaps.isEmpty() && groups.isEmpty();
        }

        /**
         * Whether row {@code index} of {@code batch}, a batch of the data file after {@link Files#mapped}, at
         * position {@code position} in the file, is deleted. {@code resolved} holds each group's key columns in
         * {@code batch} ({@link #resolve}).
         *
         * @param position the row's position in the file
         * @param resolved each group's key columns, a null for a column the file lacks
         * @param index    the row's index in the batch
         * @return true when a position delete or an equality key removes it
         */
        public boolean deleted(final long position, final List<List<Column>> resolved, final int index) {
            for (final var bitmap : bitmaps) {
                if (bitmap.contains(position)) {
                    return true;
                }
            }
            for (var k = 0; k < groups.size(); k++) {
                if (groups.get(k).keys().contains(key(resolved.get(k), groups.get(k).uuids(), index))) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Each group's key columns in {@code batch}, resolved by field id as {@link Files#field} resolves them: a
         * data file written before a rename keeps the old name, and resolving by the current name would read a
         * NULL column whose key then matched a NULL delete key in every row. A column the file lacks is null, its
         * values NULL, as the Iceberg spec reads a column a file lacks.
         *
         * @param batch the batch, after {@link Files#mapped}
         * @return the columns, one list per group
         */
        public List<List<Column>> resolve(final Table batch) {
            final var resolved = new ArrayList<List<Column>>(groups.size());
            for (final var group : groups) {
                final var columns = new ArrayList<Column>(group.ids().size());
                for (var j = 0; j < group.ids().size(); j++) {
                    columns.add(Files.field(batch, group.ids().get(j), group.columns().get(j)).orElse(null));
                }
                resolved.add(columns);
            }
            return resolved;
        }
    }

    /**
     * A deletion vector and the data file it applies to.
     */
    private record Vector(Location target, Roaring bitmap) {
    }

    /**
     * The resident bytes of a scan's delete indexes, LIMIT past the cap.
     */
    private static final class Budget {

        private final long cap;
        private long used;

        Budget(final long cap) {
            this.cap = cap;
        }

        void charge(final long bytes) {
            if (bytes <= 0) {
                return;
            }
            used += bytes;
            if (used > cap) {
                throw new Malformed(new ErrorDetails(Kind.LIMIT, "Iceberg delete indexes exceed the " + cap
                        + "-byte budget (position + equality deletes resident together); the table needs compaction "
                        + "or a larger deleteBudgetBytes"));
            }
        }
    }
}
