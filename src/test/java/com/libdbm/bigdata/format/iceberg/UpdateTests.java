package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.format.iceberg.internal.Deletes;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.DEFAULTS;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.STORAGE;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.constant;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.data;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.files;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.live;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.mutations;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.plan;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.range;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.read;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.snapshots;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.summary;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.text;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.texts;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.write;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergMutations#update}, both strategies: each strategy, a partition-only UPDATE of a whole file, both
 * strategies giving the same rows, and copy-on-write over a file of several batches. A setter giving the wrong number
 * of values is INVALID. Also: an assignment to a column the table lacks, a NULL set in a required column and in a
 * required nested field, and a setter's own Err.
 */
@Timeout(120)
class UpdateTests {

    private Path path;
    private Location root;

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    private void prepare(final String mode, final long[] values, final String... partitions) {
        write(root, rows(values), partitions);
        Tables.properties(path, Map.of("write.update.mode", mode));
    }

    @Test
    void testBothUpdateStrategiesGiveTheSameRows() {
        final var read = new LinkedHashMap<String, List<String>>();
        for (final var mode : List.of("merge-on-read", "copy-on-write")) {
            final var at = path.resolveSibling(mode);
            final var location = Location.file(at.toString());
            write(location, rows(range(12)), "p");
            Tables.properties(at, Map.of("write.update.mode", mode));
            ok(mutations(location).update(ids(id -> id % 5 == 0), Map.of("name", text("name", (rows, i) -> "u"
                    + rows.column("id").value().orElseThrow().value(i)), "p", constant("p", 9)), null));
            ok(mutations(location).update(ids(id -> id == 6), Map.of("name", text("name", (rows, i) -> "again")),
                    null));
            read.put(mode, texts(location));
        }
        assertEquals(read.get("merge-on-read"), read.get("copy-on-write"));
    }

    @Test
    void testAnAssignmentToAColumnTheTableLacksIsInvalid() {
        write(root, rows(0, 1));
        final var before = snapshots(path).size();
        failsWith(mutations(root).update(ids(id -> true), Map.of("typo", text("typo", (rows, i) -> "x")), null),
                Kind.INVALID, "Update assigns to \"typo\", which is not a column of " + root + " (id, name, p)");
        assertEquals(before, snapshots(path).size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"copy-on-write", "merge-on-read"})
    void testANullSetInARequiredColumnIsInvalidAndCommitsNothing(final String mode) {
        prepare(mode, new long[]{0, 1, 2});
        final var before = snapshots(path).size();
        final var written = files(path);
        final Mutations.Setter nulls = chunk -> Columns.values("p", DataType.INT64,
                Collections.nCopies(chunk.size(), null));
        // Core refuses a NULL in a non-nullable top-level column as the setter's values are taken.
        failsWith(mutations(root).update(ids(id -> id == 1), Map.of("p", nulls), null), Kind.INVALID,
                "Column \"p\" is non-nullable but the value at index");
        assertEquals(before, snapshots(path).size());
        assertEquals(written, files(path));
        assertEquals(List.of("0 n0 0", "1 n1 1", "2 n2 2"), DeleteTests.rows(root));
    }

    @ParameterizedTest
    @ValueSource(strings = {"copy-on-write", "merge-on-read"})
    void testANullSetInARequiredNestedFieldIsInvalidAndCommitsNothing(final String mode) {
        final var struct = Field.nested("s", DataType.STRUCT, List.of(Field.of("a", DataType.INT64, false)));
        final var id = Field.of("id", DataType.INT64, false);
        final var values = new ArrayList<Object>();
        for (var i = 0L; i < 3; i++) {
            values.add(Map.of("a", i));
        }
        final var columns = List.of(ok(Columns.values("id", DataType.INT64, List.of(0L, 1L, 2L))),
                ok(Columns.of(struct, values)));
        write(root, ok(Table.of("t", columns, new Schema(List.of(id, struct)))));
        Tables.properties(path, Map.of("write.update.mode", mode));
        final var written = files(path);
        final Mutations.Setter holes = chunk -> {
            final var hole = new HashMap<String, Object>();
            hole.put("a", null);
            return Columns.of(struct, Collections.nCopies(chunk.size(), hole));
        };
        // Refused as the new rows' table is built (core's Columns.validate walks nested children), before any commit.
        failsWith(mutations(root).update(ids(at -> at == 1), Map.of("s", holes), null), Kind.INVALID,
                "Column s contains nulls but schema field s.a is declared non-nullable");
        assertEquals(written, files(path));
        assertEquals(List.of(0L, 1L, 2L), DeleteTests.live(root));
    }

    @Test
    void testASettersOwnErrIsTheOutcomeAndCommitsNothing() {
        write(root, rows(0, 1, 2));
        final var written = new HashSet<>(files(path));
        failsWith(mutations(root).update(ids(id -> id == 1), Map.of("name", chunk -> Result.fail(Kind.INVALID,
                "no such function")), null), Kind.INVALID, "no such function");
        assertEquals(written, files(path));
        assertEquals(List.of("0 n0 0", "1 n1 1", "2 n2 2"), DeleteTests.rows(root));
    }

    /**
     * The Iceberg and Parquet options shape the files an update writes.
     */
    @Test
    void testParquetOptionsShapeTheFilesAnUpdateWrites() throws IOException {
        write(root, rows(1, 2, 3));
        Tables.properties(path, Map.of("write.update.mode", "copy-on-write"));
        final Set<Path> before;
        try (var paths = Files.walk(path)) {
            before = paths.filter(file -> file.toString().endsWith(".parquet")).collect(Collectors.toSet());
        }
        ok(new IcebergMutations(STORAGE, root, DEFAULTS.toBuilder().parquet(ParquetOptions.builder().rows(1).build())
                .build()).update(ids(id -> id == 2), Map.of("name",
                        text("name", (rows, i) -> rows.column("name")
                                .value().orElseThrow().values().get(i).toString())),
                        null));
        final var groups = new ArrayList<Integer>();
        try (var paths = Files.walk(path)) {
            for (final var file : paths.filter(file -> file.toString().endsWith(".parquet") && !before.contains(file))
                    .toList()) {
                groups.add(ok(Reader.footer(STORAGE, Location.file(file.toString()))).groups().size());
            }
        }
        assertEquals(List.of(3), groups);
    }

    @Nested
    class UpdateMode {

        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testASetterSeesOnlyTheMatchedRowsAndAWhereEachLiveRowOnce(final String mode) {
            prepare(mode, range(6));
            Tables.properties(path, Map.of("write.delete.mode", "merge-on-read"));
            ok(mutations(root).delete(ids(id -> id == 5), null));
            final var asked = new AtomicInteger();
            final var given = new ArrayList<Long>();
            final var version = ok(mutations(root).update(chunk -> {
                asked.addAndGet(chunk.size());
                return ids(id -> id == 0 ? null : id % 2 == 1).apply(chunk);
            }, Map.of("name", chunk -> {
                chunk.column("id").value().orElseThrow().values().forEach(id -> given.add((Long) id));
                return text("name", (rows, i) -> "odd" + rows.column("id").value().orElseThrow().value(i)).apply(chunk);
            }), null));
            assertTrue(version.getAsLong() > 0);
            assertEquals(5, asked.get());
            assertEquals(List.of(1L, 3L), given.stream().sorted().toList());
            assertEquals(List.of("0 n0 0", "1 odd1 1", "2 n2 2", "3 odd3 0", "4 n4 1"), DeleteTests.rows(root));
        }

        // The partition decides the file: every row of it matches, and no Where runs over its rows.
        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testAPartitionOnlyUpdateOfAWholeFile(final String mode) {
            prepare(mode, range(6), "p");
            ok(mutations(root).update(chunk -> {
                final var answers = new ArrayList<Boolean>();
                for (final var p : chunk.column("p").value().orElseThrow().values()) {
                    answers.add(p != null && (Long) p == 1);
                }
                return BoolColumn.of("where", answers);
            }, Map.of("name", text("name", (rows, i) -> "u")), new Reads(Set.of("p"), null)));
            // Either mode replaces the file: removed, its rows written anew, no row marked.
            assertEquals(List.of("1", "0"), List.of(summary(path).get("deleted-data-files"),
                    summary(path).get("added-position-deletes")));
            assertEquals(List.of("0 n0 0", "1 u 1", "2 n2 2", "3 n3 0", "4 u 1", "5 n5 2"), DeleteTests.rows(root));
        }

        // A whole file with a position delete is replaced by its live rows, its position delete file removed with it.
        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testAPartitionOnlyUpdateReplacesAWholeFileAndItsPositionDeletes(final String mode) {
            prepare(mode, range(6), "p");
            Tables.properties(path, Map.of("write.delete.mode", "merge-on-read"));
            ok(mutations(root).delete(ids(id -> id == 4), null));
            ok(mutations(root).update(chunk -> {
                final var answers = new ArrayList<Boolean>();
                for (final var p : chunk.column("p").value().orElseThrow().values()) {
                    answers.add(p != null && (Long) p == 1);
                }
                return BoolColumn.of("where", answers);
            }, Map.of("name", text("name", (rows, i) -> "u")), new Reads(Set.of("p"), null)));
            final var summary = summary(path);
            assertEquals(List.of("1", "0", "1", "1"), List.of(summary.get("deleted-data-files"),
                    summary.get("added-position-deletes"), summary.get("removed-delete-files"),
                    summary.get("added-records")), summary.toString());
            assertEquals(List.of("0 n0 0", "1 u 1", "2 n2 2", "3 n3 0", "5 n5 2"), DeleteTests.rows(root));
        }

        // A whole file whose rows were all deleted has no live row: the UPDATE removes it and its position deletes.
        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testAPartitionOnlyUpdateRemovesAWholeFileWithNoLiveRow(final String mode) {
            prepare(mode, range(6), "p");
            Tables.properties(path, Map.of("write.delete.mode", "merge-on-read"));
            ok(mutations(root).delete(ids(id -> id == 1 || id == 4), null));
            ok(mutations(root).update(chunk -> {
                final var answers = new ArrayList<Boolean>();
                for (final var p : chunk.column("p").value().orElseThrow().values()) {
                    answers.add(p != null && (Long) p == 1);
                }
                return BoolColumn.of("where", answers);
            }, Map.of("name", text("name", (rows, i) -> "u")), new Reads(Set.of("p"), null)));
            final var summary = summary(path);
            assertEquals(List.of("1", "1"), List.of(summary.get("deleted-data-files"),
                    summary.get("removed-delete-files")), summary.toString());
            assertEquals(List.of("0 n0 0", "2 n2 2", "3 n3 0", "5 n5 2"), DeleteTests.rows(root));
        }

        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testASetterThatGivesTheWrongNumberOfValuesCommitsNothing(final String mode) {
            prepare(mode, new long[]{0, 1, 2});
            final var before = snapshots(path).size();
            final var written = files(path);
            final Mutations.Setter wrong = chunk -> Columns.values("p", DataType.INT64,
                    Collections.nCopies(chunk.size() + 1, 9L));
            final var setters = new LinkedHashMap<String, Mutations.Setter>();
            setters.put("name", text("name", (rows, i) -> "x"));
            setters.put("p", wrong);
            failsWith(mutations(root).update(ids(id -> true), setters, null), Kind.INVALID,
                    "The setter of p gave 4 values for 3 rows");
            assertEquals(before, snapshots(path).size());
            assertEquals(written, files(path));
            assertEquals(List.of("0 n0 0", "1 n1 1", "2 n2 2"), DeleteTests.rows(root));
        }

        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write identity on p", "copy-on-write bucket[4] on id",
                "merge-on-read identity on p", "merge-on-read bucket[4] on id"})
        void testASetOnAPartitionSourceColumnMovesTheRow(final String run) {
            final var mode = run.substring(0, run.indexOf(' '));
            final var identity = run.endsWith("identity on p");
            if (identity) {
                prepare(mode, range(9), "p");
            } else {
                write(root, rows(range(9)));
                Tables.respec(path, List.of(List.of("id", "bucket[4]", "id_bucket")));
                Tables.properties(path, Map.of("write.update.mode", mode));
            }
            ok(mutations(root).update(ids(id -> id == 1), Map.of("p", constant("p", 7), "id", constant("id", 100)),
                    null));
            final var rows = DeleteTests.rows(root);
            assertTrue(rows.contains("100 n1 7"));
            assertTrue(rows.stream().noneMatch(row -> row.startsWith("1 ")));
            // The new row's file carries the partition its new values give.
            final var scan = plan(root);
            final var key = identity ? "p" : "id_bucket";
            final var expected = identity ? (Object) 7L
                    : Transform.parse("bucket[4]").orElseThrow().apply(100L, DataType.INT64);
            final var deletes = Deletes.index(STORAGE, scan, DEFAULTS);
            var found = false;
            for (final var file : scan.data()) {
                // Iceberg's Files, beside java.nio.file.Files in DeleteTests.
                try (var live = com.libdbm.bigdata.format.iceberg.internal.Files.live(STORAGE, scan, deletes, file,
                        null, null, DEFAULTS.parquet(), 100)) {
                    final var values = live.flatMap(batch -> batch.rows().column("id").value().orElseThrow().values()
                            .stream()).toList();
                    if (values.contains(100L)) {
                        assertEquals(expected, file.entry().file().partition().get(key));
                        assertEquals(identity ? 0 : 1, file.spec());
                        found = true;
                    }
                }
            }
            assertTrue(found);
            // The commit keeps the table's specs and default.
            assertEquals(identity ? 0L : 1L, DeleteTests.metadata(path).get("default-spec-id"));
            assertEquals(identity ? 1 : 2, ((List<?>) DeleteTests.metadata(path).get("partition-specs")).size());
        }

        @Test
        void testRewritesNoDataFile() {
            prepare("merge-on-read", range(6), "p");
            final var before = data(root);
            ok(mutations(root).update(ids(id -> id < 2), Map.of("name", text("name", (rows, i) -> "x")), null));
            assertTrue(data(root).containsAll(before));
            assertEquals(2, plan(root).positions().size());
        }
    }

    @Nested
    class CopyOnWriteOverAFileOfSeveralBatches {

        @Test
        void testUpdateDecidesEachRowOnceAndSetsOnlyTheMatched() {
            // 25,000 rows in one file, which reads as three batches; every 1,000th row matches.
            final var values = range(25_000);
            write(root, rows(values));
            final var decided = new AtomicInteger();
            final var set = new AtomicInteger();
            ok(mutations(root).update(chunk -> {
                decided.addAndGet(chunk.size());
                return ids(id -> id % 1000 == 0).apply(chunk);
            }, Map.of("name", chunk -> {
                set.addAndGet(chunk.size());
                return text("name", (rows, row) -> "u").apply(chunk);
            }), null));
            assertEquals(values.length, decided.get());
            assertEquals(25, set.get());
            final var table = read(root);
            assertEquals(values.length, table.size());
            assertEquals(LongStream.of(values).filter(id -> id % 1000 == 0).boxed().collect(Collectors.toSet()),
                    table.rows().stream().filter(row -> "u".equals(row.get("name"))).map(row -> row.get("id"))
                            .collect(Collectors.toSet()));
        }
    }
}
