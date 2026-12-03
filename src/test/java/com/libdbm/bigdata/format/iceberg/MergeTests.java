package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.constant;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.data;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.live;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.mutations;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.plan;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.range;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.read;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.snapshots;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.text;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.texts;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.write;
import static com.libdbm.bigdata.format.iceberg.Handmade.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link IcebergMutations#merge}, both strategies, with SQL's cardinality: each strategy, both strategies giving the
 * same rows, copy-on-write over a file of several batches, new rows of different partitions never sharing a file, and a
 * table with no snapshot. Also: two unmatched source rows on one key both inserted, a NULL key never matching, a source
 * over its caps, and the key checks.
 */
@Timeout(120)
class MergeTests {

    private Path path;
    private Location root;

    /**
     * A {@link Mutations.Pair} giving the string {@code name} the text {@code value} of each target row.
     */
    private static Mutations.Pair named(final String name, final String value) {
        return (target, source) -> text(name, (rows, i) -> value).apply(target);
    }

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    private void prepare(final String mode, final long[] values) {
        write(root, rows(values), "p");
        Tables.properties(path, Map.of("write.merge.mode", mode));
    }

    @Test
    void testBothMergeStrategiesGiveTheSameRows() {
        final var read = new LinkedHashMap<String, List<String>>();
        for (final var mode : List.of("merge-on-read", "copy-on-write")) {
            final var at = path.resolveSibling(mode);
            final var location = Location.file(at.toString());
            write(location, rows(range(12)), "p");
            Tables.properties(at, Map.of("write.merge.mode", mode));
            final var update = new LinkedHashMap<String, Mutations.Pair>();
            update.put("name", (target, source) -> text("name", (rows, i) -> "m"
                    + source.column("id").value().orElseThrow().value(i)).apply(target));
            update.put("p", (target, source) -> constant("p", 9).apply(target));
            ok(mutations(location).merge(rows(2, 5, 8, 20, 21), List.of("id"), update, false, true));
            ok(mutations(location).merge(rows(1, 9), List.of("id"), null, true, false));
            read.put(mode, texts(location));
        }
        assertEquals(read.get("merge-on-read"), read.get("copy-on-write"));
    }

    @Test
    void testNewRowsOfDifferentPartitionsNeverShareAFile() {
        // Two string tuples whose values, joined as text, would read the same.
        final var fields = List.of(Field.of("id", DataType.INT64, false), Field.of("a", DataType.STRING, true),
                Field.of("b", DataType.STRING, true));
        write(root, table(fields, List.of(List.of(0L), List.of("x"), List.of("y"))), "a", "b");
        ok(mutations(root).merge(table(fields, List.of(List.of(1L, 2L), List.of("a\u0000String:b", "a"),
                List.of("c", "b\u0000String:c"))), List.of("id"), null, true, true));
        final var values = new HashSet<String>();
        plan(root).data().forEach(file -> values.add(file.entry().file().partition().values().toString()));
        assertEquals(3, values.size());
    }

    @Test
    void testTwoUnmatchedSourceRowsOnOneKeyAreBothInserted() {
        prepare("copy-on-write", new long[]{0, 1});
        // SQL's cardinality concerns a target row: rows sharing a key that matches none are each inserted.
        ok(mutations(root).merge(rows(1, 5, 5), List.of("id"), Map.of("name", named("name", "u")), false, true));
        assertEquals(List.of("0 n0 0", "1 u 1", "5 n5 2", "5 n5 2"), read(root).rows().stream().map(row -> row.get(
                "id") + " " + row.get("name") + " " + row.get("p")).sorted().toList());
    }

    @Test
    void testANullKeyNeverMatchesAndIsInserted() {
        final var fields = List.of(Field.of("id", DataType.INT64, true), Field.of("name", DataType.STRING, true));
        final var nulls = new ArrayList<Long>();
        nulls.add(null);
        nulls.add(1L);
        write(root, table(fields, List.of(nulls, List.of("t0", "t1"))));
        ok(mutations(root).merge(table(fields, List.of(nulls, List.of("s0", "s1"))), List.of("id"),
                Map.of("name", named("name", "u")), false, true));
        assertEquals(List.of("1 u", "null s0", "null t0"), read(root).rows().stream().map(row -> row.get("id") + " "
                + row.get("name")).sorted().toList());
    }

    @Test
    void testASourceOverItsCapsIsALimit() {
        write(root, rows(0, 1));
        final var mutations = mutations(root);
        failsWith(mutations.merge(rows(1, 2, 3), List.of("id"), null, false, true, new ScanOptions(2L, null, null,
                null, null)), Kind.LIMIT, "Iceberg merge source has 3 rows, over the 2 cap; pre-aggregate or split "
                        + "the source");
        failsWith(mutations.merge(rows(1, 2, 3), List.of("id"), null, false, true, new ScanOptions(null, 1L, null,
                null, null)), Kind.LIMIT, "overhead for the in-memory index it builds), over the 1 cap; "
                        + "pre-aggregate or split the source");
        assertEquals(List.of(0L, 1L), live(root));
    }

    @Test
    void testTheKeysMustBeColumnsOfBothSides() {
        write(root, rows(0, 1));
        failsWith(mutations(root).merge(rows(1), List.of(), null, false, true), Kind.INVALID,
                "Iceberg merge requires at least one join key (on)");
        failsWith(mutations(root).merge(rows(1), List.of("missing"), null, false, true), Kind.INVALID,
                "Iceberg merge join key \"missing\" must be a column of both the source and the target (" + root
                        + ")");
        failsWith(mutations(root).merge(rows(1), List.of("id"), Map.of("typo", named("typo", "x")), false, true),
                Kind.INVALID, "Merge updates \"typo\", which is not a column of " + root);
    }

    @Nested
    class MergeMode {

        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testAPairSeesOnlyTheMatchedRowsAligned(final String mode) {
            prepare(mode, new long[]{0, 1, 2, 3});
            final var pairs = new ArrayList<String>();
            ok(mutations(root).merge(rows(1, 3, 7), List.of("id"), Map.of("name", (target, source) -> {
                final var from = source.column("id").value().orElseThrow().values();
                final var to = target.column("id").value().orElseThrow().values();
                for (var k = 0; k < target.size(); k++) {
                    pairs.add(to.get(k) + "=" + from.get(k));
                }
                return text("name", (rows, i) -> "src" + from.get(i)).apply(target);
            }), false, true));
            assertEquals(List.of("1=1", "3=3"), pairs.stream().sorted().toList());
            assertEquals(List.of("0 n0 0", "1 src1 1", "2 n2 2", "3 src3 0", "7 n7 1"), DeleteTests.rows(root));
        }

        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testAMatchedDeleteAndAnInsertOnlyMerge(final String mode) {
            prepare(mode, new long[]{0, 1, 2, 3});
            ok(mutations(root).merge(rows(1, 2), List.of("id"), null, true, false));
            assertEquals(List.of("0 n0 0", "3 n3 0"), DeleteTests.rows(root));
            ok(mutations(root).merge(rows(3, 9), List.of("id"), null, false, true));
            assertEquals(List.of("0 n0 0", "3 n3 0", "9 n9 0"), DeleteTests.rows(root));
        }

        @ParameterizedTest
        @ValueSource(strings = {"copy-on-write", "merge-on-read"})
        void testTwoSourceRowsOnOneKeyAreACardinalityViolation(final String mode) {
            prepare(mode, new long[]{0, 1});
            final var written = DeleteTests.files(path);
            failsWith(mutations(root).merge(rows(1, 1), List.of("id"), Map.of("name", named("name", "x")), false,
                    true), Kind.INVALID,
                    "Iceberg MERGE cardinality violation: multiple source rows match the target "
                            + "row with join key 1; dedupe the source before merging");
            assertEquals(List.of("0 n0 0", "1 n1 1"), DeleteTests.rows(root));
            assertEquals(written, DeleteTests.files(path));
        }

        @Test
        void testRewritesNoDataFile() {
            prepare("merge-on-read", range(6));
            final var before = data(root);
            ok(mutations(root).merge(rows(1, 2), List.of("id"), Map.of("name", named("name", "m")), false, true));
            assertTrue(data(root).containsAll(before));
            assertEquals(List.of("0 n0 0", "1 m 1", "2 m 2", "3 n3 0", "4 n4 1", "5 n5 2"), DeleteTests.rows(root));
        }
    }

    @Nested
    class CopyOnWriteOverAFileOfSeveralBatches {

        @Test
        void testMergePairsOnlyTheMatchedRows() {
            // 25,000 rows in one file, which reads as three batches; every 1,000th row matches.
            final var values = range(25_000);
            write(root, rows(values));
            final var paired = new AtomicInteger();
            ok(mutations(root).merge(rows(LongStream.of(values).filter(id -> id % 1000 == 0).toArray()),
                    List.of("id"), Map.of("name", (target, source) -> {
                        paired.addAndGet(target.size());
                        return text("name", (rows, row) -> "m").apply(target);
                    }), false, true));
            assertEquals(25, paired.get());
            final var table = read(root);
            assertEquals(values.length, table.size());
            assertEquals(25, table.rows().stream().filter(row -> "m".equals(row.get("name"))).count());
        }
    }

    @Nested
    class ATableWithNoSnapshot {

        private static Table rows(final long... ids) {
            final var values = new ArrayList<Map<String, ?>>();
            for (final var id : ids) {
                final var row = new LinkedHashMap<String, Object>();
                row.put("id", id);
                row.put("name", "n" + id);
                values.add(row);
            }
            return ok(Table.rows("t", values));
        }

        // A table whose metadata has no snapshot, as one created by another engine before any write.
        @BeforeEach
        void setup() {
            write(root, rows(0));
            Tables.patch(path, metadata -> {
                metadata.put("snapshots", List.of());
                metadata.put("snapshot-log", List.of());
                metadata.put("refs", Map.of());
                metadata.put("current-snapshot-id", -1L);
            });
            assertEquals(0, read(root).size());
        }

        @Test
        void testAnAppendWritesTheFirstSnapshot() {
            write(root, rows(1));
            assertEquals(List.of(1L), live(root));
        }

        @Test
        void testAMergeReturnsTheVersionItCommitted() {
            final var committed = ok(mutations(root).merge(rows(1, 2, 3, 4, 5), List.of("id"), null, false, true));
            assertEquals(OptionalLong.of(Tables.version(Tables.latest(path).getFileName().toString())), committed);
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), live(root));
        }

        @Test
        void testTwoConcurrentMergesInsertEachKeyOnce() throws Exception {
            final var tasks = new ArrayList<Callable<Result<OptionalLong, ErrorDetails>>>();
            for (var i = 0; i < 2; i++) {
                tasks.add(() -> mutations(root).merge(rows(1, 2), List.of("id"), null, false, true));
            }
            for (final var result : ConcurrencyTests.race(tasks)) {
                assertInstanceOf(Ok.class, result, String.valueOf(result));
            }
            assertEquals(List.of(1L, 2L), live(root));
        }

        @Test
        void testAnUpdateOfAColumnTheTableLacksIsInvalid() {
            failsWith(mutations(root).update(chunk -> BoolColumn.of("where", Collections.nCopies(chunk.size(), true)),
                    Map.of("typo", chunk -> Result.ok(chunk.column("id").value().orElseThrow())), null), Kind.INVALID,
                    "Update assigns to \"typo\", which is not a column of ");
            assertTrue(snapshots(path).isEmpty());
        }
    }
}
