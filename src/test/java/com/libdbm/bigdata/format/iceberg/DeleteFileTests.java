package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.iceberg.internal.Manifests;
import com.libdbm.bigdata.format.iceberg.internal.Plan;
import com.libdbm.bigdata.format.iceberg.internal.Plan.DataFile;
import com.libdbm.bigdata.format.iceberg.internal.Plan.Entry;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Position and equality deletes, added as another engine would, over tables written here, with the rule for a NULL
 * in an equality delete and the delete budget over a written table. Partition-scoped deletes and an
 * unpartitioned-spec equality delete after partition evolution need a partitioned write, and are in
 * {@code PartitionTests}.
 */
@Timeout(60)
class DeleteFileTests {

    private static final IcebergOptions DEFAULTS = IcebergOptions.defaults();
    private static final IcebergWriter WRITER = new IcebergWriter(DEFAULTS);
    private static final IcebergReader READER = new IcebergReader(DEFAULTS);
    private static final ScanOptions WHOLE = ScanOptions.defaults();
    private static final LocalStorage STORAGE = new LocalStorage();
    private static final AvroOptions AVRO = AvroOptions.defaults();

    private static final Field ID = Field.of("id", DataType.INT64, false);

    private Path path;
    private Location root;

    /**
     * A required INT64 {@code id} column of {@code values}.
     */
    private static Table ids(final Long... values) {
        return table(List.of(ID), List.of(List.of(values)));
    }

    /**
     * One equality-delete column {@code name} of {@code values}, carrying field id {@code id} (none when null).
     */
    private static Table keys(final String name, final Integer id, final Long... values) {
        return table(List.of(Field.of(name, DataType.INT64, false).withId(id)), List.of(List.of(values)));
    }

    private static long size(final Location location) {
        try {
            return Files.size(Path.of(location.path()));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static List<Object> sorted(final Table table, final String column) {
        final var out = new ArrayList<>(table.column(column).value().orElseThrow().values());
        out.sort(null);
        return out;
    }

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> metadata() {
        try {
            return new LinkedHashMap<>((Map<String, Object>) ok(JSON.parse(Files.readString(Tables.latest(path)),
                    true)));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * The current snapshot's first manifest's recorded path: the data manifest of a table written once.
     */
    @SuppressWarnings("unchecked")
    private String manifest() {
        final var snapshot = ((List<Map<String, Object>>) metadata().get("snapshots")).getLast();
        final var list = Location.file(URI.create((String) snapshot.get("manifest-list")).getPath());
        try (var records = Manifests.list(STORAGE, list, AVRO)) {
            return records.findFirst().orElseThrow().path();
        }
    }

    /**
     * The field id of the current schema's top-level {@code name}.
     */
    @SuppressWarnings("unchecked")
    private int id(final String name) {
        final var schema = ((List<Map<String, Object>>) metadata().get("schemas")).getFirst();
        return ((List<Map<String, Object>>) schema.get("fields")).stream().filter(field -> name.equals(field.get(
                "name"))).map(field -> ((Long) field.get("id")).intValue()).findFirst().orElseThrow();
    }

    /**
     * {@code rows} written as the Parquet file {@code data/<name>}.
     */
    private Location parquet(final String name, final Table rows) {
        final var location = Location.file(path.resolve("data/" + name).toString());
        ok(new ParquetWriter(ParquetOptions.defaults()).write(STORAGE, location, rows));
        return location;
    }

    /**
     * The delete manifest {@code metadata/<name>} of one ADDED {@code content} file at {@code file}, at
     * {@code sequence} (null to inherit), naming {@code equality} field ids.
     */
    private Location deletes(final String name, final int content, final Location file, final long records,
            final Long sequence, final List<Integer> equality) {
        final var location = Location.file(path.resolve("metadata/" + name).toString());
        final var delete = new DataFile(content, file.toString(), "PARQUET", Map.of(), records, size(file), null,
                null, null, null, null, null, null, null, equality, null, null, null, null, null);
        Manifests.write(STORAGE, location, AVRO, List.of(), false,
                List.of(new Entry(Plan.ADDED, 1L, sequence, sequence, delete)));
        return location;
    }

    /**
     * Publishes the next metadata version: the current one, changed by {@code edit}, with a new current snapshot
     * listing {@code manifests} inline (no manifest list), at {@code last-sequence-number} plus {@code step}.
     */
    @SuppressWarnings("unchecked")
    private void snapshot(final List<String> manifests, final long step, final Consumer<Map<String, Object>> edit) {
        final var metadata = metadata();
        edit.accept(metadata);
        final var snapshots = new ArrayList<>((List<Map<String, Object>>) metadata.get("snapshots"));
        final var id = (Long) snapshots.getLast().get("snapshot-id") + 1;
        final var sequence = (Long) metadata.get("last-sequence-number") + step;
        final var snapshot = new LinkedHashMap<String, Object>();
        snapshot.put("snapshot-id", id);
        snapshot.put("sequence-number", sequence);
        snapshot.put("timestamp-ms", System.currentTimeMillis());
        snapshot.put("manifests", manifests);
        snapshot.put("summary", Map.of("operation", "overwrite"));
        snapshot.put("schema-id", 0L);
        snapshots.add(snapshot);
        metadata.put("snapshots", snapshots);
        metadata.put("current-snapshot-id", id);
        metadata.put("last-sequence-number", sequence);
        metadata.put("refs", Map.of("main", Map.of("snapshot-id", id, "type", "branch")));
        try {
            Files.writeString(Tables.next(path), JSON.write(metadata));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @Test
    void testPositionDeletesFilterRowsStreamedDeleteRead() {
        // A base table of four rows, at positions 0 to 3.
        ok(WRITER.write(STORAGE, root, ids(10L, 20L, 30L, 40L)));
        final var data = manifest();
        final String file;
        try (var entries = Manifests.entries(STORAGE, Location.file(URI.create(data).getPath()), AVRO, 0)) {
            file = entries.findFirst().orElseThrow().file().path();
        }
        // A position-delete file removing positions 1 and 3 (ids 20 and 40).
        final var rows = table(List.of(Field.of("file_path", DataType.STRING, false),
                Field.of("pos", DataType.INT64, false)), List.of(List.of(file, file), List.of(1L, 3L)));
        final var delete = deletes("del-m0.avro", Plan.POSITION, parquet("del-pos.parquet", rows), 2, null, null);
        snapshot(List.of(data, delete.toString()), 1, json -> {
        });
        assertEquals(List.of(10L, 30L), sorted(ok(READER.read(STORAGE, root, WHOLE)), "id"));
    }

    @Test
    void testAnEqualityDeleteNamingNoFieldIdsIsRejected() {
        ok(WRITER.write(STORAGE, root, ids(10L, 20L, 30L)));
        // A delete file naming id 10 whose manifest declares no equality ids: unchecked, it would build an empty key
        // matching every row, silently dropping them all.
        final var file = parquet("del-eq-empty.parquet", keys("id", null, 10L));
        final var delete = deletes("del-eq-empty.avro", Plan.EQUALITY, file, 1, 999L, List.of());
        snapshot(List.of(manifest(), delete.toString()), 1000, json -> {
        });
        failsWith(READER.read(STORAGE, root, WHOLE), Kind.CORRUPT);
    }

    @Test
    void testAnEqualityDeleteAppliesWhenItsKeyIsNotSelected() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var id : List.of(10L, 20L, 30L)) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", id);
            row.put("v", "v" + id);
            rows.add(row);
        }
        ok(WRITER.write(STORAGE, root, ok(Table.rows("t", rows))));
        final var id = id("id");
        final var file = parquet("del-eq-unselected.parquet", keys("id", id, 10L));
        final var delete = deletes("del-eq-unselected.avro", Plan.EQUALITY, file, 1, 999L, List.of(id));
        snapshot(List.of(manifest(), delete.toString()), 1000, json -> {
        });
        final List<Table> batches;
        try (var stream = READER.batches(STORAGE, root, 1024, ScanOptions.builder().projection(List.of("v"))
                .build())) {
            batches = stream.map(batch -> ok(batch)).toList();
        }
        final var values = new ArrayList<Object>();
        for (final var batch : batches) {
            assertEquals(List.of("v"), batch.schema().fields().stream().map(Field::name).toList());
            values.addAll(batch.column("v").value().orElseThrow().values());
        }
        assertEquals(List.of("v20", "v30"), values);
    }

    @Test
    @SuppressWarnings("unchecked")
    void testEqualityDeleteMatchesByFieldIdAcrossAColumnRename() {
        // Iceberg identity is the field id: files written before a rename keep the old name, so matching by the
        // current schema's name would read a NULL column from them and keep rows that should be deleted.
        ok(WRITER.write(STORAGE, root, ids(7L, 8L, 9L)));
        final var id = id("id");
        // An equality-delete file for id 7, written before the rename: its column has the old name and the id.
        final var file = parquet("del-eq-rename.parquet", keys("id", id, 7L));
        final var delete = deletes("del-eq-rename-m0.avro", Plan.EQUALITY, file, 1, 999L, List.of(id));
        // An external rename: the same field id, a new name.
        snapshot(List.of(manifest(), delete.toString()), 1000, json -> {
            final var schema = ((List<Map<String, Object>>) json.get("schemas")).getFirst();
            ((List<Map<String, Object>>) schema.get("fields")).getFirst().put("name", "ident");
        });
        assertEquals(List.of(8L, 9L), sorted(ok(READER.read(STORAGE, root, WHOLE)), "ident"),
                "id=7 must be deleted despite the rename");
    }

    /**
     * A NULL in an equality delete deletes the rows whose key is NULL (the Iceberg spec's rule:
     * an equality delete records what a writer deleted), and nothing else.
     */
    @Test
    void testANullKeyDeletesANullRow() {
        final var key = Field.of("k", DataType.INT64);
        ok(WRITER.write(STORAGE, root, table(List.of(ID, key), List.of(List.of(1L, 2L, 3L),
                Arrays.asList(5L, null, 6L)))));
        final var id = id("k");
        final var rows = table(List.of(key.withId(id)), List.of(Collections.singletonList((Long) null)));
        final var delete = deletes("del-eq-null.avro", Plan.EQUALITY, parquet("del-eq-null.parquet", rows), 1, 999L,
                List.of(id));
        snapshot(List.of(manifest(), delete.toString()), 1000, json -> {
        });
        assertEquals(List.of(1L, 3L), sorted(ok(READER.read(STORAGE, root, WHOLE)), "id"));
    }

    /**
     * The delete indexes of a read over a written table are charged to {@code budget}.
     */
    @Test
    void testTheDeleteBudgetCapsAWrittenTablesDeletes() {
        ok(WRITER.write(STORAGE, root, ids(10L, 20L, 30L)));
        final var id = id("id");
        final var delete = deletes("del-eq.avro", Plan.EQUALITY, parquet("del-eq.parquet", keys("id", id, 10L)), 1,
                999L, List.of(id));
        snapshot(List.of(manifest(), delete.toString()), 1000, json -> {
        });
        final var error = failsWith(new IcebergReader(DEFAULTS.toBuilder().budget(1).build()).read(STORAGE, root,
                WHOLE), Kind.LIMIT);
        assertTrue(error.message().contains("deleteBudgetBytes"), error.message());
        assertEquals(List.of(20L, 30L), sorted(ok(READER.read(STORAGE, root, WHOLE)), "id"));
    }
}
