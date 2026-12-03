package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.BiFunction;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.DeleteTests.mutations;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.MutationTests.rows;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.UpdateTests.layout;
import static com.libdbm.bigdata.format.delta.UpdateTests.place;
import static com.libdbm.bigdata.format.delta.UpdateTests.prepare;
import static com.libdbm.bigdata.format.delta.UpdateTests.regioned;
import static com.libdbm.bigdata.format.delta.UpdateTests.rowsOf;
import static com.libdbm.bigdata.format.delta.UpdateTests.zoned;
import static com.libdbm.bigdata.format.delta.WriterTests.ids;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaMutations#merge}, both strategies: the merge, streamed across batch boundaries, the source caps, an
 * explicit schema's strictness, bounded streaming writers, MERGE cardinality, composite keys, and a batch and a
 * partitioned UPDATE. The row callbacks are {@link Mutations.Pair}s over each matched pair, and the source caps those
 * of a {@link ScanOptions}. Repeated source keys that match no target row are inserted; a repeated key that matches
 * one is refused, with its message; no keys; and an updated column the table lacks.
 */
@Timeout(60)
class MergeTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    /**
     * A row pair: a {@link Mutations.Pair} of {@code column} giving {@code value} of each matched pair.
     */
    static Mutations.Pair pair(final String column, final DataType type,
            final BiFunction<Map<String, Object>, Map<String, Object>, Object> value) {
        return (target, source) -> {
            final var values = new ArrayList<Object>(target.size());
            for (var i = 0; i < target.size(); i++) {
                values.add(value.apply(target.row(i), source.row(i)));
            }
            return Columns.values(column, type, values);
        };
    }

    /**
     * A pair setting {@code name} to the source row's {@code name}.
     */
    private static Map<String, Mutations.Pair> sourced() {
        return Map.of("name", pair("name", DataType.STRING, (target, source) -> source.get("name")));
    }

    /**
     * A table of an {@code id} and a {@code name}, {@code n<id>} unless given.
     */
    private static Table named(final List<Long> ids, final List<String> names) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < ids.size(); i++) {
            rows.add(row("id", ids.get(i), "name", names.get(i)));
        }
        return table(new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING,
                false))), rows);
    }

    /**
     * Each row's {@code id} to its {@code name}.
     */
    private static Map<Long, Object> names(final Path path) {
        final var out = new HashMap<Long, Object>();
        for (final var row : read(path, null).rows()) {
            out.put((Long) row.get("id"), row.get("name"));
        }
        return out;
    }

    private Path path() {
        return directory.resolve("tbl");
    }

    private OptionalLong merge(final Table source, final List<String> on, final Map<String, Mutations.Pair> update,
            final boolean delete, final boolean insert) {
        return ok(mutations(LOCAL, location(path())).merge(source, on, update, delete, insert));
    }

    @Test
    void testAMergeWithNoKeysIsInvalid() {
        ok(WRITER.write(LOCAL, location(path()), ids(1)));
        failsWith(mutations(LOCAL, location(path())).merge(ids(1), List.of(), null, false, true), Kind.INVALID,
                "Delta merge requires at least one join key (on)");
    }

    @Test
    void testAMergeUpdatingAColumnTheTableLacksIsInvalid() {
        ok(WRITER.write(LOCAL, location(path()), ids(1)));
        failsWith(mutations(LOCAL, location(path())).merge(ids(1), List.of("id"), Map.of("nmae", pair("nmae",
                DataType.STRING, (target, source) -> "x")), false, true), Kind.INVALID,
                "Merge updates \"nmae\", which is not a column of " + location(path()));
    }

    @Nested
    class DeltaWriterMerge {

        @Test
        void testUpsertUpdateMatchedAndInsertNotMatched() {
            ok(WRITER.write(LOCAL, location(path()), ids(0, 1, 2, 3, 4)));
            merge(named(List.of(3L, 5L), List.of("s3", "s5")), List.of("id"), sourced(), false, true);
            assertEquals(Map.of(0L, "n0", 1L, "n1", 2L, "n2", 3L, "s3", 4L, "n4", 5L, "s5"), names(path()));
        }

        @Test
        void testMatchedDeleteAndNoInsert() {
            ok(WRITER.write(LOCAL, location(path()), ids(0, 1, 2, 3, 4)));
            merge(named(List.of(2L, 3L), List.of("x", "y")), List.of("id"), null, true, false);
            assertEquals(List.of(0L, 1L, 4L), FixtureTests.ids(read(path(), null)));
        }

        @Test
        void testInsertOnlyWhenNothingMatches() {
            ok(WRITER.write(LOCAL, location(path()), ids(0, 1)));
            merge(named(List.of(7L, 8L), List.of("s7", "s8")), List.of("id"), null, false, true);
            assertEquals(Map.of(0L, "n0", 1L, "n1", 7L, "s7", 8L, "s8"), names(path()));
        }

        @Test
        void testMergesIntoAPartitionedTableKeepingEachRowInItsPartition() {
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("region")).build()).write(LOCAL,
                    location(path()), regioned(List.of(1L, 2L, 3L), List.of("US", "US", "EU"))));
            merge(regioned(List.of(1L, 4L), List.of("US", "EU")), List.of("id"), Map.of("name", pair("name",
                    DataType.STRING, (target, source) -> "merged")), false, true);
            assertEquals(List.of("1 merged US", "2 n2 US", "3 n3 EU", "4 n4 EU"), read(path(), null).rows().stream()
                    .map(row -> row.get("id") + " " + row.get("name") + " " + row.get("region")).sorted().toList());
        }
    }

    @Nested
    class StreamedMutationsAcrossBatchBoundaries {

        @Test
        void testMergeDeleteThatEmptiesAFileTombstonesWithNoReplacement() {
            ok(WRITER.write(LOCAL, location(path()), ids(1, 2, 3)));
            merge(ids(1, 2, 3), List.of("id"), null, true, false);
            assertEquals(0, read(path(), null).size());
            assertEquals(List.of(), ok(new DeltaLog(LOCAL, location(path())).snapshot(null, null)).files());
        }
    }

    /**
     * The MERGE source caps.
     */
    @Nested
    class TheMERGESourceCaps {

        @Test
        void testAMERGEThroughMutationsWhichCannotSetThemNamesNone() {
            // The caps are passed to DeltaMutations' package-private merge.
            ok(WRITER.write(LOCAL, location(path()), ids(1)));
            final var mutations = new DeltaMutations(LOCAL, location(path()), DeltaOptions.defaults());
            for (final var caps : List.of(ScanOptions.builder().maxRows(1L).build(),
                    ScanOptions.builder().maxBytes(1L).build())) {
                final var error = failsWith(mutations.merge(ids(1, 2), List.of("id"), null, false, true, caps),
                        Kind.LIMIT);
                assertTrue(error.message().startsWith("Delta merge source "), error.message());
                assertTrue(error.message().endsWith(" cap; pre-aggregate or split the source"), error.message());
            }
        }
    }

    /**
     * A merge source over its cap is a LIMIT; the caps reach {@link DeltaMutations}' package-private merge, as in
     * {@link TheMERGESourceCaps}.
     */
    @Nested
    class WriterMergeCap {

        @Test
        void testAMergeSourceOverTheCapReturnsALimitError() {
            ok(WRITER.write(LOCAL, location(path()), ids(1, 2, 3)));
            failsWith(mutations(LOCAL, location(path())).merge(ids(2, 3, 4, 5), List.of("id"), null, false, true,
                    ScanOptions.builder().maxRows(2L).build()), Kind.LIMIT,
                    "Delta merge source has 4 rows, over the "
                            + "2 cap; pre-aggregate or split the source");
        }

        @Test
        void testUnderTheCapTheMergeUpsertsNormally() {
            ok(WRITER.write(LOCAL, location(path()), ids(1, 2, 3)));
            ok(mutations(LOCAL, location(path())).merge(ids(3, 4), List.of("id"), null, false, true,
                    ScanOptions.builder().maxRows(100L).build()));
            assertEquals(List.of(1L, 2L, 3L, 4L), FixtureTests.ids(read(path(), null)));
        }
    }

    @Nested
    class ExplicitSchemaStrictnessDelta {

        @Test
        void testDeltaMergeWithASourceMissingAJoinKeyThrows() {
            ok(WRITER.write(LOCAL, location(path()), ids(1, 2)));
            final var source = table(new Schema(List.of(Field.of("name", DataType.STRING))), List.of(row("name",
                    "z")));
            failsWith(mutations(LOCAL, location(path())).merge(source, List.of("id"), null, false, true), Kind.INVALID,
                    "Delta merge join key \"id\" must be a column of both the source and the target ("
                            + location(path()) + ")");
        }
    }

    /**
     * A bounded merge: the caps reach {@link DeltaMutations}' package-private merge, as in
     * {@link TheMERGESourceCaps}.
     */
    @Nested
    class BoundedStreamingWritersDelta {

        @Test
        void testDeltaMergeRejectsASourceOverTheByteBudget() {
            ok(WRITER.write(LOCAL, location(path()), WriterTests.only(1)));
            final var big = "x".repeat(4096);
            final var rows = new ArrayList<Map<String, Object>>();
            for (long i = 0; i < 200; i++) {
                rows.add(row("id", i, "name", big));
            }
            final var source = table(new Schema(List.of(Field.of("id", DataType.INT64, false),
                    Field.of("name", DataType.STRING))), rows);
            failsWith(mutations(LOCAL, location(path())).merge(source, List.of("id"), null, false, true,
                    ScanOptions.builder().maxBytes(4096L).build()), Kind.LIMIT,
                    "(×2.0 overhead for the in-memory "
                            + "index it builds), over the 4096 cap; pre-aggregate or split the source");
        }
    }

    @Nested
    class MERGECardinality {

        private Table source(final List<Long> ids, final List<String> names) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < ids.size(); i++) {
                rows.add(row("id", ids.get(i), "name", names.get(i)));
            }
            return table(new Schema(List.of(Field.of("id", DataType.INT64), Field.of("name", DataType.STRING,
                    false))), rows);
        }

        private Table base(final boolean nullable, final long... ids) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (final var id : ids) {
                rows.add(row("id", id, "name", "n" + id));
            }
            return table(new Schema(List.of(Field.of("id", DataType.INT64, nullable), Field.of("name",
                    DataType.STRING, false))), rows);
        }

        @Test
        void testDuplicateSourceKeysThrowWhenAMATCHEDActionIsPresent() {
            // A target row (1) matches both source rows.
            ok(WRITER.write(LOCAL, location(path()), base(false, 1, 2)));
            failsWith(mutations(LOCAL, location(path())).merge(source(List.of(1L, 1L), List.of("x", "y")),
                    List.of("id"), sourced(), false, true), Kind.INVALID,
                    "Delta MERGE cardinality violation: multiple source rows match the target row with join key 1; "
                            + "dedupe the source before merging");
            assertEquals(Map.of(1L, "n1", 2L, "n2"), names(path()));
        }

        @Test
        void testANULLJoinKeyNeverMatchesItIsInsertedNotMerged() {
            ok(WRITER.write(LOCAL, location(path()), base(true, 1, 2)));
            final var rows = new ArrayList<Map<String, Object>>();
            rows.add(row("id", null, "name", "fresh"));
            final var source = table(new Schema(List.of(Field.of("id", DataType.INT64), Field.of("name",
                    DataType.STRING, false))), rows);
            ok(mutations(LOCAL, location(path())).merge(source, List.of("id"), sourced(), false, true));
            assertEquals(List.of("fresh", "n1", "n2"), read(path(), null).column("name").value().orElseThrow().values()
                    .stream().map(value -> (String) value).sorted().toList());
        }

        @Test
        void testDuplicateSourceKeysMatchingNoTargetRowAreInserted() {
            // Only a repeated key that matches a target row is refused.
            ok(WRITER.write(LOCAL, location(path()), base(true, 1, 2)));
            ok(mutations(LOCAL, location(path())).merge(source(List.of(2L, 5L, 5L), List.of("two", "x", "y")),
                    List.of("id"), sourced(), false, true));
            assertEquals(List.of("1 n1", "2 two", "5 x", "5 y"), read(path(), null).rows().stream()
                    .map(row -> row.get("id") + " " + row.get("name")).sorted().toList());
        }

        @Test
        void testDuplicateSourceKeysWithNoMatchedActionAreNotAViolation() {
            ok(WRITER.write(LOCAL, location(path()), base(true, 1, 2)));
            assertEquals(OptionalLong.empty(), ok(mutations(LOCAL, location(path())).merge(source(List.of(1L, 1L),
                    List.of("x", "y")), List.of("id"), null, false, true)));
        }
    }

    @Nested
    class CompositeKeys {

        private Table keyed(final List<Long> first, final List<Long> second, final List<String> names) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < first.size(); i++) {
                rows.add(row("id1", first.get(i), "id2", second.get(i), "name", names.get(i)));
            }
            return table(new Schema(List.of(Field.of("id1", DataType.INT64, false), Field.of("id2", DataType.INT64,
                    false), Field.of("name", DataType.STRING, false))), rows);
        }

        @Test
        void testDeltaMERGEOnACompositeKeyDoesNotCollideTuples() {
            // Two rows whose (id1, id2) tuples both read "123" when joined as text.
            ok(WRITER.write(LOCAL, location(path()), keyed(List.of(1L, 12L), List.of(23L, 3L), List.of("a", "b"))));
            merge(keyed(List.of(1L), List.of(23L), List.of("UPDATED")), List.of("id1", "id2"), sourced(), false,
                    false);
            final var pairs = new HashMap<String, Object>();
            for (final var row : read(path(), null).rows()) {
                pairs.put(row.get("id1") + "_" + row.get("id2"), row.get("name"));
            }
            assertEquals("UPDATED", pairs.get("1_23"));
            assertEquals("b", pairs.get("12_3"));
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

        private void prepare(final boolean vectors, final long... values) {
            final var all = vectors ? LongStream.concat(LongStream.of(values), LongStream.of(99)).toArray() : values;
            ok(WRITER.write(LOCAL, location(at()), rows(all)));
            if (vectors) {
                VectorRuleTests.vectors(at());
                assertEquals(OptionalLong.of(2), ok(mutations(LOCAL, location(at())).delete(id(id -> id == 99), null)));
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testMERGEAPairSeesOnlyTheMatchedRowsAligned(final boolean vectors) {
            prepare(vectors, 0, 1, 2, 3);
            final var pairs = new ArrayList<String>();
            final var version = ok(new DeltaMutations(LOCAL, location(at()), DeltaOptions.defaults()).merge(
                    rows(1, 3, 7), List.of("id"), Map.of("name", (target, source) -> {
                        for (var k = 0; k < target.size(); k++) {
                            pairs.add(target.row(k).get("id") + "," + source.row(k).get("id"));
                        }
                        return Columns.values("name", DataType.STRING,
                                source.column("name").value().orElseThrow().values()
                                        .stream().map(name -> "src " + name).toList());
                    }), false, true));
            assertEquals(OptionalLong.of(vectors ? 3 : 1), version);
            assertEquals(List.of("1,1", "3,3"), pairs.stream().sorted().toList());
            assertEquals(Map.of(0L, "n0", 1L, "src n1", 2L, "n2", 3L, "src n3", 7L, "n7"), names(at()));
        }

        /**
         * A {@code price} decimal(10, {@code scale}) of {@code unscaled}, and a {@code name} {@code label}.
         */
        private Table priced(final List<Long> unscaled, final int scale, final String label) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (final var value : unscaled) {
                rows.add(row("price", BigInteger.valueOf(value), "name", label));
            }
            return table(new Schema(List.of(Field.decimal("price", 10, scale).withNullable(false),
                    Field.of("name", DataType.STRING))), rows);
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testMERGEMatchesDecimalKeysByValueAtAnyScale(final boolean vectors) {
            // 1.50 and 2.50 in the target; 1.5 and 0.15 in the source. 0.15 at scale 2 is unscaled 15, as 1.5 is
            // at scale 1: only value decides.
            ok(WRITER.write(LOCAL, location(at()), priced(List.of(150L, 250L), 2, "old")));
            if (vectors) {
                ok(WRITER.write(LOCAL, location(at()), priced(List.of(999L), 2, "gone")));
                ok(mutations(LOCAL, location(at())).delete(DeleteTests.where(row -> "gone".equals(row.get("name"))),
                        null));
            }
            ok(mutations(LOCAL, location(at())).merge(priced(List.of(15L, 15L), 1, "new").filter(new int[]{0}),
                    List.of("price"), sourced(), false, true));
            ok(mutations(LOCAL, location(at())).merge(priced(List.of(15L), 2, "small"), List.of("price"), null, false,
                    true));
            final var table = read(at(), null);
            final var named = new ArrayList<String>();
            for (var i = 0; i < table.size(); i++) {
                named.add(table.column("price").value().orElseThrow().value(i) + " "
                        + table.column("name").value().orElseThrow()
                                .value(i));
            }
            assertEquals(List.of("15 small", "150 new", "250 old"), named.stream().sorted().toList());
        }

        @Test
        void testMERGEWritesOnlyTheChangedRows() {
            prepare(true, 0, 1, 2, 3, 4, 5);
            final var log = new DeltaLog(LOCAL, location(at()));
            final var before = ok(log.snapshot(null, null)).files().stream().map(DeltaLog.Add::path).toList();
            ok(mutations(LOCAL, location(at())).merge(rows(1, 2), List.of("id"), Map.of("name", pair("name",
                    DataType.STRING, (target, source) -> "x")), false, false));
            log.refresh();
            final var after = ok(log.snapshot(null, null)).files();
            final var added = after.stream().filter(file -> !before.contains(file.path())).toList();
            assertEquals(1, added.size());
            final var written = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL,
                    location(at().resolve(added.getFirst().path())), ScanOptions.defaults()));
            assertEquals(2, written.size());
            // A matched delete writes no data file at all.
            final var deleting = after.stream().map(DeltaLog.Add::path).toList();
            ok(mutations(LOCAL, location(at())).merge(rows(3), List.of("id"), null, true, true));
            log.refresh();
            assertTrue(ok(log.snapshot(null, null)).files().stream().allMatch(file -> deleting.contains(
                    file.path())));
            assertEquals(Map.of(0L, "n0", 1L, "x", 2L, "x", 4L, "n4", 5L, "n5"), names(at()));
        }
    }

    @Nested
    class Partitioned {

        private Path at() {
            return directory.resolve("t");
        }

        @ParameterizedTest
        @MethodSource("com.libdbm.bigdata.format.delta.UpdateTests#partitionings")
        void testMERGEUpdatesDeletesAndInsertsByPartition(final List<String> by, final boolean vectors) {
            prepare(at(), by, vectors, 0, 1, 2, 3);
            ok(mutations(LOCAL, location(at())).merge(zoned(1, 2, 8), List.of("id"), Map.of(
                    "name", pair("name", DataType.STRING, (target, source) -> "m" + source.get("id")),
                    "p", pair("p", DataType.INT64, (target, source) -> 5L)), false, true));
            ok(mutations(LOCAL, location(at())).merge(zoned(3), List.of("id"), null, true, true));
            assertEquals(List.of("0 n0 0 a", "1 m1 5 b", "2 m2 5 a", "8 n8 2 a"), rowsOf(at()));
            final var files = layout(at());
            assertTrue(files.contains(place(by, 5, "b")), files::toString);
            assertTrue(files.contains(place(by, 2, "a")), files::toString);
        }
    }
}
