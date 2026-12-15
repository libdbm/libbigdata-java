package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.DeleteTests.where;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.MutationTests.rows;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.WriterTests.ids;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaMutations#update}, both strategies: the update, streamed across batch boundaries, an explicit schema's
 * strictness, a batch and a partitioned UPDATE, and an UPDATE that writes too many partitions failing as a write
 * does. A setter giving the wrong number of values is INVALID. The row callbacks are {@link Mutations.Where}s and
 * {@link Mutations.Setter}s over each row.
 */
@Timeout(120)
class UpdateTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    /**
     * A row assignment: a {@link Mutations.Setter} of {@code column} giving {@code value} of each row.
     */
    static Mutations.Setter set(final String column, final DataType type,
            final Function<Map<String, Object>, Object> value) {
        return rows -> {
            final var values = new ArrayList<Object>(rows.size());
            for (var i = 0; i < rows.size(); i++) {
                values.add(value.apply(rows.row(i)));
            }
            return Columns.values(column, type, values);
        };
    }

    /**
     * A setter of the string {@code column} giving {@code text} to every row.
     */
    static Mutations.Setter text(final String column, final String text) {
        return rows -> Columns.values(column, DataType.STRING, Collections.nCopies(rows.size(), text));
    }

    /**
     * Each row's {@code id} to its {@code name}, at {@code version} (null for the latest).
     */
    private static Map<Long, Object> names(final Path path, final Long version) {
        final var out = new HashMap<Long, Object>();
        for (final var row : read(path, version).rows()) {
            assertNull(out.put((Long) row.get("id"), row.get("name")), "an id is repeated");
        }
        return out;
    }

    /**
     * A table of an {@code id}, a {@code name} {@code n<id>} and a {@code region}.
     */
    static Table regioned(final List<Long> ids, final List<String> regions) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < ids.size(); i++) {
            rows.add(row("id", ids.get(i), "name", "n" + ids.get(i), "region", regions.get(i)));
        }
        return table(new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING,
                false), Field.of("region", DataType.STRING, false))), rows);
    }

    /**
     * A table of {@code ids} with a string {@code z}, {@code a} for an even id.
     */
    static Table zoned(final long... ids) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var id : ids) {
            rows.add(row("id", id, "name", "n" + id, "p", id % 3, "z", id % 2 == 0 ? "a" : "b"));
        }
        return table(new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING),
                Field.of("p", DataType.INT64, false), Field.of("z", DataType.STRING))), rows);
    }

    /**
     * Each partitioning and strategy.
     */
    static List<Arguments> partitionings() {
        final var out = new ArrayList<Arguments>();
        for (final var vectors : List.of(false, true)) {
            for (final var by : List.of(List.of("p"), List.of("p", "z"))) {
                out.add(Arguments.of(by, vectors));
            }
        }
        return out;
    }

    /**
     * Writes {@code zoned(values)} partitioned by {@code by}, with the deletionVectors feature when asked.
     */
    static void prepare(final Path at, final List<String> by, final boolean vectors, final long... values) {
        final var all = vectors ? LongStream.concat(LongStream.of(values), LongStream.of(99)).toArray() : values;
        ok(new DeltaWriter(DeltaOptions.builder().partitions(by).build()).write(LOCAL, location(at), zoned(all)));
        if (vectors) {
            VectorRuleTests.vectors(at);
            assertEquals(OptionalLong.of(2), ok(mutations(LOCAL, location(at)).delete(id(id -> id == 99), null)));
        }
    }

    /**
     * The place of a file of partition {@code p} and {@code z}, as {@link #layout} shows it.
     */
    static String place(final List<String> by, final long p, final String z) {
        return by.size() == 1 ? "p=" + p + "/ {p=" + p + "}" : "p=" + p + "/z=" + z + "/ {p=" + p + ", z=" + z + "}";
    }

    /**
     * Each row as {@code id name p z}, sorted.
     */
    static List<String> rowsOf(final Path at) {
        return read(at, null).rows().stream().map(row -> row.get("id") + " " + row.get("name") + " " + row.get("p")
                + " " + row.get("z")).sorted().toList();
    }

    /**
     * Each live file's directory and partition values, distinct and sorted.
     */
    static List<String> layout(final Path at) {
        final var files = new TreeSet<String>();
        for (final var file : ok(new DeltaLog(LOCAL, location(at)).snapshot(null, null)).files()) {
            final var path = URLDecoder.decode(file.path(), StandardCharsets.UTF_8);
            files.add(path.substring(0, path.lastIndexOf('/') + 1) + " " + new LinkedHashMap<>(file.partitions()));
        }
        return List.copyOf(files);
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    private OptionalLong update(final Mutations.Where where, final Map<String, Mutations.Setter> set) {
        return ok(mutations(LOCAL, location(path())).update(where, set, null));
    }

    @Test
    void testAnUPDATEThatWritesTooManyPartitionsFailsAsAWriteDoes() {
        final var memory = new MemoryStorage();
        final var at = Location.parse("mem://dml/t").value();
        final var values = LongStream.rangeClosed(0, Limits.PARTITIONS).toArray();
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("z")).build()).write(memory, at,
                zoned(values)));
        failsWith(mutations(memory, at).update(where(row -> true), Map.of("z", set("z", DataType.STRING,
                row -> "z" + row.get("id"))), null), Kind.LIMIT, "partitions");
        assertEquals(values.length, ok(new DeltaReader(DeltaOptions.defaults()).read(memory, at,
                ScanOptions.defaults())).size());
        // Nothing the failed update wrote is left.
        try (var entries = memory.list(at, true)) {
            assertEquals(2, entries.map(entry -> entry.value().location().name()).filter(name -> name.endsWith(
                    ".parquet")).count());
        }
    }

    @Nested
    class MutationsUpdateMerge {

        @Test
        void testTheDefaultWriterIsFencedHoldsTheCommitLock() {
            ok(WRITER.write(LOCAL, location(path()), ids(1, 2)));
            assertEquals(Map.of(1L, "n1", 2L, "n2"), names(path(), null));
            assertTrue(Files.exists(path().resolve("_delta_log/_commit.lock")));
        }
    }

    @Nested
    class DeltaWriterUpdate {

        @Test
        void testUpdatesMatchingRowsTimeTravelPreservesTheOriginal() {
            ok(WRITER.write(LOCAL, location(path()), ids(0, 1, 2, 3, 4)));
            assertEquals(OptionalLong.of(1), update(id(id -> id >= 3), Map.of("name", text("name", "X"))));
            assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2", 3L, "X", 4L, "X"), names(path(), null));
            assertEquals("n3", names(path(), 0L).get(3L));
        }

        @Test
        void testNoMatchIsANoOp() {
            ok(WRITER.write(LOCAL, location(path()), ids(0, 1, 2)));
            assertEquals(OptionalLong.empty(), update(id(id -> id > 100), Map.of("name", text("name", "X"))));
        }

        @Test
        void testThePredicateIsEvaluatedExactlyOncePerLiveRow() {
            ok(WRITER.write(LOCAL, location(path()), ids(0, 1, 2, 3, 4)));
            final var calls = new HashMap<Long, Integer>();
            update(id(id -> {
                calls.merge(id, 1, Integer::sum);
                return id >= 3;
            }), Map.of("name", text("name", "X")));
            assertEquals(Map.of(0L, 1, 1L, 1, 2L, 1, 3L, 1, 4L, 1), calls);
        }

        @Test
        void testANoMatchUpdateLeavesTheDataFilesByteIdentical() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), ids(0, 1, 2)));
            final var before = parquet();
            update(id(id -> id > 100), Map.of("name", text("name", "X")));
            final var after = parquet();
            assertEquals(before.keySet(), after.keySet());
            before.forEach((file, bytes) -> assertArrayEquals(bytes, after.get(file)));
        }

        private Map<Path, byte[]> parquet() throws IOException {
            final var out = new HashMap<Path, byte[]>();
            try (var files = Files.list(path())) {
                for (final var file : files.filter(file -> file.toString().endsWith(".parquet")).toList()) {
                    out.put(file, Files.readAllBytes(file));
                }
            }
            return out;
        }

        @Test
        void testUpdateAppliesOnTopOfADeletionVector() {
            ok(WRITER.write(LOCAL, location(path()), ids(0, 1, 2, 3, 4)));
            ok(mutations(LOCAL, location(path())).delete(id(id -> id == 2), null));
            update(id(id -> id >= 3), Map.of("name", text("name", "X")));
            assertEquals(Map.of(0L, "n0", 1L, "n1", 3L, "X", 4L, "X"), names(path(), null));
        }

        @Test
        void testPredicateFiresOncePerLiveRowAcrossMULTIPLEBatchesAndADV() {
            // The decisions are keyed by live-row ordinal; over several batches and a deletion vector, a misaligned
            // index would update the wrong rows or ask twice. Over 10,000 rows forces several batches.
            ok(WRITER.write(LOCAL, location(path()), ids(LongStream.range(0, 25_000).toArray())));
            ok(mutations(LOCAL, location(path())).delete(id(id -> id % 100 == 0), null));
            final var calls = new HashMap<Long, Integer>();
            update(id(id -> {
                calls.merge(id, 1, Integer::sum);
                return id % 3 == 0;
            }), Map.of("name", text("name", "X")));
            assertEquals(24_750, calls.size());
            assertTrue(calls.values().stream().allMatch(count -> count == 1));
            assertTrue(calls.keySet().stream().noneMatch(id -> id % 100 == 0), "deleted rows are never seen");
            final var rows = names(path(), null);
            assertEquals(24_750, rows.size());
            assertEquals("X", rows.get(3L));
            assertEquals("n1", rows.get(1L));
            assertFalse(rows.containsKey(300L));
        }

        @Test
        void testUpdatesAPartitionedTableKeepingEachRowInItsPartition() {
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region")).build()).write(LOCAL,
                    location(path()), regioned(List.of(1L, 2L, 3L), List.of("US", "US", "EU"))));
            update(id(id -> id == 1), Map.of("name", text("name", "X")));
            assertEquals(List.of("1 X US", "2 n2 US", "3 n3 EU"), read(path(), null).rows().stream()
                    .map(row -> row.get("id") + " " + row.get("name") + " " + row.get("region")).sorted().toList());
            final var files = ok(new DeltaLog(LOCAL, location(path())).snapshot(null, null)).files();
            assertTrue(files.stream().allMatch(file -> file.partitions().get("region") != null));
        }
    }

    @Nested
    class StreamedMutationsAcrossBatchBoundaries {

        @Test
        void testDeleteSpanningABatchBoundaryExcludesExactlyTheRightRows() {
            ok(WRITER.write(LOCAL, location(path()), ids(LongStream.range(0, 15_000).toArray())));
            ok(mutations(LOCAL, location(path())).delete(id(id -> id >= 9000 && id < 11_000), null));
            final var rows = names(path(), null);
            assertEquals(13_000, rows.size());
            assertTrue(rows.containsKey(8999L));
            assertFalse(rows.containsKey(9000L));
            assertFalse(rows.containsKey(10_999L));
            assertTrue(rows.containsKey(11_000L));
        }

        @Test
        void testUpdateAcrossABatchBoundaryRewritesExactlyTheMatchingRows() {
            ok(WRITER.write(LOCAL, location(path()), ids(LongStream.range(0, 15_000).toArray())));
            assertEquals(OptionalLong.of(1), update(id(id -> id >= 9500 && id < 10_500),
                    Map.of("name", text("name", "X"))));
            final var rows = names(path(), null);
            assertEquals(15_000, rows.size());
            assertEquals("n9499", rows.get(9499L));
            assertEquals("X", rows.get(9500L));
            assertEquals("X", rows.get(10_499L));
            assertEquals("n10500", rows.get(10_500L));
        }
    }

    @Nested
    class ExplicitSchemaStrictnessDelta {

        @Test
        void testDeltaUpdateToATypoDColumnThrowsWasASilentNoOp() {
            ok(WRITER.write(LOCAL, location(path()), table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("name", DataType.STRING))), List.of(row("id", 1L, "name", "a"),
                            row("id", 2L, "name", "b")))));
            failsWith(mutations(LOCAL, location(path())).update(id(id -> id == 1), Map.of("nmae", text("nmae", "X")),
                    null), Kind.INVALID,
                    "Update assigns to \"nmae\", which is not a column of " + location(path())
                            + " (id, name)");
        }
    }

    /**
     * A batch UPDATE under each strategy.
     */
    @Nested
    class BatchUPDATE {

        private Path at() {
            return directory.resolve("t");
        }

        private DeltaMutations mutations() {
            return new DeltaMutations(LOCAL, location(at()), DeltaOptions.defaults());
        }

        /**
         * A table of {@code values}, with the deletionVectors feature when {@code vectors}.
         */
        private void prepare(final boolean vectors, final long... values) {
            final var all = vectors ? LongStream.concat(LongStream.of(values), LongStream.of(99)).toArray() : values;
            ok(WRITER.write(LOCAL, location(at()), rows(all)));
            if (vectors) {
                VectorRuleTests.vectors(at());
                assertEquals(OptionalLong.of(2), ok(mutations().delete(id(id -> id == 99), null)));
            }
        }

        /**
         * The files under the table's root outside its log.
         */
        private List<String> files() throws IOException {
            try (var paths = Files.walk(at())) {
                return paths.filter(Files::isRegularFile).map(file -> at().relativize(file).toString())
                        .filter(name -> !name.startsWith("_delta_log")).sorted().toList();
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testAPartitionOnlyUPDATERewritesAWholeFile(final boolean vectors) {
            // The partition decides the file: every row of it matches, so it is rewritten whole in either strategy,
            // with no deletion vector.
            final var values = vectors ? new long[]{0, 1, 2, 3, 4, 5, 99} : new long[]{0, 1, 2, 3, 4, 5};
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL, location(at()),
                    rows(values)));
            if (vectors) {
                ok(mutations().delete(id(id -> id == 99), null));
            }
            ok(mutations().update(where(row -> (Long) row.get("p") == 1L), Map.of("name", text("name", "u")),
                    new Reads(Set.of("p"), null)));
            final var snapshot = ok(new DeltaLog(LOCAL, location(at())).snapshot(null, null));
            final var vectored = new ArrayList<Object>();
            snapshot.files().stream().filter(file -> "1".equals(file.partitions().get("p")))
                    .forEach(file -> vectored.add(file.vector()));
            assertEquals(Collections.singletonList(null), vectored);
            assertEquals(Map.of(0L, "n0", 1L, "u", 2L, "n2", 3L, "n3", 4L, "u", 5L, "n5"), names(at(), null));
        }

        @Test
        void testAPartitionOnlyUPDATEOfATableWithVectorsRewritesAWholeFileWithNoVector() {
            // Every live row of the file matches, so it is rewritten whole, though the table writes deletion vectors
            // and the file already has one.
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL, location(at()),
                    rows(0, 1, 2, 3, 4, 5, 99)));
            VectorRuleTests.vectors(at());
            ok(mutations().delete(id(id -> id == 99), null));
            final var before = ok(new DeltaLog(LOCAL, location(at())).snapshot(null, null));
            assertTrue(before.files().stream().anyMatch(file -> file.vector() != null), "the table has a vector");
            ok(mutations().update(where(row -> (Long) row.get("p") == 0L), Map.of("name", text("name", "u")),
                    new Reads(Set.of("p"), null)));
            final var snapshot = ok(new DeltaLog(LOCAL, location(at())).snapshot(null, null));
            final var vectored = new ArrayList<Object>();
            snapshot.files().stream().filter(file -> "0".equals(file.partitions().get("p")))
                    .forEach(file -> vectored.add(file.vector()));
            assertEquals(Collections.singletonList(null), vectored);
            assertEquals(Map.of(0L, "u", 1L, "n1", 2L, "n2", 3L, "u", 4L, "n4", 5L, "n5"), names(at(), null));
        }

        @Test
        void testAPartitionOnlyUPDATERemovesAWholeFileWithNoLiveRow() {
            // Every row of the p = 1 file is in its deletion vector, so the file has no live row: the UPDATE the
            // partition decides removes it, and writes nothing in its place.
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL, location(at()),
                    rows(0, 1, 2, 3, 4, 5)));
            VectorRuleTests.vectors(at());
            ok(mutations().delete(id(id -> id == 1 || id == 4), null));
            final var before = ok(new DeltaLog(LOCAL, location(at())).snapshot(null, null));
            assertTrue(before.files().stream().anyMatch(file -> "1".equals(file.partitions().get("p"))),
                    "the p = 1 file is kept by the DELETE");
            ok(mutations().update(where(row -> (Long) row.get("p") == 1L), Map.of("name", text("name", "u")),
                    new Reads(Set.of("p"), null)));
            final var snapshot = ok(new DeltaLog(LOCAL, location(at())).snapshot(null, null));
            assertEquals(List.of(), snapshot.files().stream().filter(file -> "1".equals(file.partitions().get("p")))
                    .toList());
            assertEquals(Map.of(0L, "n0", 2L, "n2", 3L, "n3", 5L, "n5"), names(at(), null));
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testASetterSeesOnlyTheMatchedRowsAndAWhereEachLiveRowOnce(final boolean vectors) {
            prepare(vectors, 0, 1, 2, 3, 4);
            final var asked = new int[1];
            final var given = new ArrayList<Long>();
            final var version = ok(mutations().update(rows -> {
                asked[0] += rows.size();
                // NULL, for row 0, does not match.
                return BoolColumn.of("where",
                        rows.column("id").value().orElseThrow().values().stream().map(id -> (Long) id == 0
                                ? null : (Boolean) ((Long) id % 2 == 1)).toList());
            }, Map.of("name", rows -> {
                final var matched = rows.column("id").value().orElseThrow().values().stream().map(id -> (Long) id)
                        .toList();
                given.addAll(matched);
                return Columns.values("name", DataType.STRING, matched.stream().map(id -> "odd" + id).toList());
            }), null));
            assertEquals(OptionalLong.of(vectors ? 3 : 1), version);
            assertEquals(5, asked[0]);
            assertEquals(List.of(1L, 3L), given);
            assertEquals(Map.of(0L, "n0", 1L, "odd1", 2L, "n2", 3L, "odd3", 4L, "n4"), names(at(), null));
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testASetterThatGivesTheWrongNumberOfValuesCommitsNothing(final boolean vectors) throws IOException {
            prepare(vectors, 0, 1, 2);
            final var before = files();
            failsWith(mutations().update(id(id -> true), Map.of("p", rows -> Columns.values("p", DataType.INT64,
                    Collections.nCopies(rows.size() + 1, 9L))), null), Kind.INVALID,
                    "The setter of p gave 4 values for 3 rows");
            assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2"), names(at(), null));
            assertEquals(before, files());
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testASetterFailingOnALaterFileRemovesTheFilesWrittenForAnEarlierOne(final boolean vectors)
                throws IOException {
            prepare(vectors, 0, 1);
            ok(WRITER.write(LOCAL, location(at()), rows(2, 3)));
            final var before = files();
            failsWith(mutations().update(id(id -> true), Map.of("p", rows -> {
                final var count = rows.column("id").value().orElseThrow().values().contains(2L) ? 1 : rows.size();
                return Columns.values("p", DataType.INT64, Collections.nCopies(count, 9L));
            }), null), Kind.INVALID);
            assertEquals(before, files());
            assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2", 3L, "n3"), names(at(), null));
        }

        @Test
        void testOnlyTheMatchedRowsAreWritten() {
            prepare(true, 0, 1, 2, 3, 4, 5);
            final var log = new DeltaLog(LOCAL, location(at()));
            final var before = ok(log.snapshot(null, null)).files().stream().map(DeltaLog.Add::path).toList();
            assertEquals(OptionalLong.of(3), ok(mutations().update(id(id -> id < 2), Map.of("name", text("name",
                    "x")), null)));
            log.refresh();
            final var after = ok(log.snapshot(null, null)).files();
            final var added = after.stream().filter(file -> !before.contains(file.path())).toList();
            assertEquals(1, added.size());
            final var written = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL,
                    location(at().resolve(added.getFirst().path())), ScanOptions.defaults()));
            assertEquals(2, written.size());
            assertEquals(1, after.stream().filter(file -> file.vector() != null).count());
            assertEquals(Map.of(0L, "x", 1L, "x", 2L, "n2", 3L, "n3", 4L, "n4", 5L, "n5"), names(at(), null));
        }

        @Test
        void testUpgradesNoProtocol() {
            prepare(false, 0, 1);
            final var log = new DeltaLog(LOCAL, location(at()));
            final var before = ok(log.snapshot(null, null)).protocol();
            assertEquals(OptionalLong.of(1), ok(mutations().update(id(id -> id == 0), Map.of("p",
                    rows -> Columns.values("p", DataType.INT64, Collections.nCopies(rows.size(), 9L))), null)));
            log.refresh();
            final var after = ok(log.snapshot(null, null));
            assertEquals(before, after.protocol());
            assertTrue(after.files().stream().allMatch(file -> file.vector() == null));
        }
    }

    @Nested
    class Partitioned {

        private Path at() {
            return directory.resolve("t");
        }

        @ParameterizedTest
        @MethodSource("com.libdbm.bigdata.format.delta.UpdateTests#partitionings")
        void testUPDATEKeepsEachRowInItsPartition(final List<String> by, final boolean vectors) {
            prepare(at(), by, vectors, 0, 1, 2, 3, 4, 5);
            // The partition column reads at its type: p is a long.
            ok(new DeltaMutations(LOCAL, location(at()), DeltaOptions.defaults()).update(
                    where(row -> Long.valueOf(1).equals(row.get("p"))), Map.of("name", text("name", "x")), null));
            assertEquals(List.of("0 n0 0 a", "1 x 1 b", "2 n2 2 a", "3 n3 0 b", "4 x 1 a", "5 n5 2 b"), rowsOf(at()));
            final var files = layout(at());
            files.forEach(file -> assertTrue(file.startsWith("p="), file));
            assertTrue(files.contains(place(by, 1, "b")), files::toString);
            assertTrue(files.contains(place(by, 1, "a")), files::toString);
            // Partition columns live in the path, not in a data file.
            for (final var file : ok(new DeltaLog(LOCAL, location(at())).snapshot(null, null)).files()) {
                final var data = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, location(at().resolve(
                        URLDecoder.decode(file.path(), StandardCharsets.UTF_8))), ScanOptions.defaults()));
                for (final var column : by) {
                    assertTrue(data.schema().field(column).isEmpty(), file.path());
                }
            }
        }

        @ParameterizedTest
        @MethodSource("com.libdbm.bigdata.format.delta.UpdateTests#partitionings")
        void testASETOnAPartitionColumnMovesTheRow(final List<String> by, final boolean vectors) {
            // Ids 1 and 4 share partition p=1; only 1 moves, so the rewrite splits one batch across two partitions.
            prepare(at(), by, vectors, 0, 1, 2, 3, 4, 5);
            ok(mutations(LOCAL, location(at())).update(id(id -> id == 1), Map.of("p", set("p", DataType.INT64,
                    row -> 7L)), null));
            assertEquals(List.of("0 n0 0 a", "1 n1 7 b", "2 n2 2 a", "3 n3 0 b", "4 n4 1 a", "5 n5 2 b"),
                    rowsOf(at()));
            final var files = layout(at());
            assertTrue(files.contains(place(by, 7, "b")), files::toString);
            assertTrue(files.contains(place(by, 1, "a")), files::toString);
        }
    }

    /**
     * Row-level changes take the writer's options. A data file outside the table under SQL DML is not tested here:
     * the engine's {@code external} setting does not reach the Delta format through {@code Formats}, whose
     * {@code Context} carries no such setting.
     */
    @Nested
    class MutationOptions {

        /**
         * Every row's {@code p} set to its {@code id}: each row to a partition of its own.
         */
        private final Map<String, Mutations.Setter> spread = Map.of("p", rows -> Columns.values("p",
                DataType.INT64, rows.column("id").value().orElseThrow().values()));

        private DeltaMutations mutations(final DeltaOptions options) {
            return new DeltaMutations(LOCAL, location(path()), options);
        }

        /**
         * The Parquet files under {@code root}.
         */
        private Set<Path> files(final Path root) throws IOException {
            try (var paths = Files.walk(root)) {
                return new TreeSet<>(paths.filter(file -> file.toString().endsWith(".parquet")).toList());
            }
        }

        @Test
        void testThePartitionCapBoundsAnUpdate() {
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL,
                    location(path()), rows(1, 2, 3, 4)));
            failsWith(mutations(DeltaOptions.builder().maxPartitions(2).build()).update(id(id -> true), spread,
                    null), Kind.LIMIT);
            ok(mutations(DeltaOptions.defaults()).update(id(id -> true), spread, null));
        }

        @Test
        void testParquetOptionsShapeTheFilesAnUpdateWrites() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), rows(1, 2, 3)));
            final var before = files(path());
            ok(mutations(DeltaOptions.builder().parquet(ParquetOptions.builder().rows(1).build()).build()).update(
                    id(id -> id == 2), Map.of("name", rows -> Columns.values("name", DataType.STRING,
                            rows.column("name").value().orElseThrow().values())),
                    null));
            final var groups = new ArrayList<Integer>();
            for (final var file : files(path())) {
                if (!before.contains(file)) {
                    groups.add(ok(Reader.footer(LOCAL, Location.file(file.toString()))).groups().size());
                }
            }
            assertEquals(List.of(3), groups);
        }

        /**
         * A table of ids 1 and 2 whose data file is moved out and logged by its absolute path.
         */
        private void outside() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), rows(1, 2)));
            final var data = files(path()).iterator().next();
            final var moved = directory.resolve("elsewhere.parquet");
            Files.move(data, moved);
            final var commit = path().resolve("_delta_log/" + "0".repeat(20) + ".json");
            final var lines = new ArrayList<String>();
            for (final var line : Files.readAllLines(commit)) {
                if (line.contains("\"add\"")) {
                    @SuppressWarnings("unchecked")
                    final var action = (Map<String, Object>) ok(JSON.parse(line, true));
                    @SuppressWarnings("unchecked")
                    final var add = new LinkedHashMap<>((Map<String, Object>) action.get("add"));
                    add.put("path", moved.toUri().toString());
                    lines.add(JSON.write(Map.of("add", add)));
                } else {
                    lines.add(line);
                }
            }
            Files.writeString(commit, String.join("\n", lines) + "\n");
        }

        @Test
        void testIsReadAndChangedOnlyWhenAllowed() throws IOException {
            outside();
            failsWith(mutations(DeltaOptions.defaults()).delete(id(id -> id == 1), null), Kind.DENIED);
            ok(mutations(DeltaOptions.builder().external(true).build()).delete(id(id -> id == 1), null));
            final var left = ok(new DeltaReader(DeltaOptions.builder().external(true).build()).read(LOCAL,
                    location(path()), ScanOptions.defaults()));
            assertEquals(List.of(2L), left.column("id").value().orElseThrow().values());
        }

        @Test
        void testSQLDMLTakesTheEnginesRule() throws IOException {
            outside();
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
                ok(engine.execute("DELETE FROM '" + path() + "' WHERE id = 2"));
                final var left = ok(engine.execute("SELECT id FROM '" + path() + "'"));
                assertEquals(List.of(1L), left.column("id").value().orElseThrow().values());
            }
        }

        /**
         * A SQL read takes the engine's rule too, before any change rewrites the file into the table.
         */
        @Test
        void testASQLReadTakesTheEnginesRule() throws IOException {
            outside();
            final var sql = "SELECT id FROM '" + path() + "' ORDER BY id";
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().build()))) {
                failsWith(engine.execute(sql), Kind.DENIED);
            }
            try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
                assertEquals(List.of(1L, 2L), ok(engine.execute(sql)).column("id").value().orElseThrow().values());
            }
        }
    }
}
