package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.ids;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.FixtureTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.WriterTests.actions;
import static com.libdbm.bigdata.format.delta.WriterTests.ids;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaMutations}, the engine's DML over a Delta table, and its DELETE: SQL DML (the {@code DeltaMutations}
 * come from {@link Formats#mutations}), a batch DELETE (a Where answering the wrong number of rows is INVALID), and
 * an error in a caller-supplied predicate being an Err. The metadata and stats, the files of a failed delete removed,
 * {@code exists}, {@code schema}, {@code insert} and a setter that throws.
 */
@Timeout(60)
class MutationTests {

    private static final DeltaWriter WRITER = new DeltaWriter(DeltaOptions.defaults());

    @TempDir
    Path directory;

    /**
     * A table of an {@code id}, a nullable string {@code name} and an int {@code p}.
     */
    static Table rows(final long... ids) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (final var id : ids) {
            rows.add(row("id", id, "name", "n" + id, "p", id % 3));
        }
        return table(new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("name", DataType.STRING),
                Field.of("p", DataType.INT64, false))), rows);
    }

    private Path path() {
        return directory.resolve("t");
    }

    private DeltaMutations mutations() {
        return new DeltaMutations(LOCAL, location(path()), DeltaOptions.defaults());
    }

    /**
     * The live {@code id}s, sorted.
     */
    private List<Long> live() {
        return FixtureTests.ids(read(path(), null));
    }

    /**
     * The files under the table's root outside its log.
     */
    private List<String> files() throws IOException {
        try (var paths = Files.walk(path())) {
            return paths.filter(Files::isRegularFile).map(file -> path().relativize(file).toString())
                    .filter(name -> !name.startsWith("_delta_log")).sorted().toList();
        }
    }

    @Test
    void testAWhereFailingOnALaterFileRemovesTheVectorWrittenForAnEarlierOne() throws IOException {
        ok(WRITER.write(LOCAL, location(path()), rows(0, 1)));
        ok(WRITER.write(LOCAL, location(path()), rows(2, 3)));
        final var before = files();
        failsWith(mutations().delete(rows -> {
            final var values = rows.column("id").value().orElseThrow().values();
            return BoolColumn.of("where", values.contains(2L) ? List.of(true) : values.stream().map(v -> true)
                    .toList());
        }, null), Kind.INVALID, "A Where gave 1 answers for 2 rows");
        assertEquals(before, files());
        assertEquals(List.of(0L, 1L, 2L, 3L), live());
    }

    @Test
    void testTheFirstDeletionVectorEnablesTheFeatureAndTheProperty() throws IOException {
        ok(WRITER.write(LOCAL, location(path()), rows(0, 1, 2)));
        VectorRuleTests.vectors(path());
        ok(mutations().delete(id(id -> id == 1), null));
        final var actions = actions(path(), 2);
        final var protocol = (Map<?, ?>) actions.get(1).get("protocol");
        assertEquals(3L, protocol.get("minReaderVersion"));
        assertEquals(7L, protocol.get("minWriterVersion"));
        assertEquals(List.of("deletionVectors"), protocol.get("readerFeatures"));
        assertEquals(List.of("appendOnly", "invariants", "deletionVectors"), protocol.get("writerFeatures"));
        final var metadata = (Map<?, ?>) actions.get(2).get("metaData");
        assertEquals(Map.of("delta.enableDeletionVectors", "true"), metadata.get("configuration"));
        // A second delete upgrades nothing more.
        ok(mutations().delete(id(id -> id == 2), null));
        assertTrue(actions(path(), 3).stream().noneMatch(action -> action.containsKey("protocol")
                || action.containsKey("metaData")));
        assertEquals(List.of(0L), live());
    }

    @Test
    void testAnAddLackingNumRecordsGainsItFromTheFooter() throws IOException {
        ok(WRITER.write(LOCAL, location(path()), rows(0, 1, 2)));
        ok(WRITER.write(LOCAL, location(path()), rows(3, 4)));
        // Version 0's add without stats, version 1's with stats lacking numRecords.
        strip(0, add -> add.remove("stats"));
        strip(1, add -> add.put("stats", "{\"nullCount\":{\"id\":0}}"));
        VectorRuleTests.vectors(path());
        ok(mutations().delete(id(id -> id == 1 || id == 4), null));
        final var stats = new ArrayList<Map<?, ?>>();
        for (final var action : actions(path(), 3)) {
            if (action.get("add") instanceof Map<?, ?> add) {
                stats.add((Map<?, ?>) ok(JSON.parse((String) add.get("stats"), true)));
            }
        }
        assertEquals(2, stats.size());
        final var counts = stats.stream().map(map -> map.get("numRecords")).collect(HashSet::new, Set::add,
                Set::addAll);
        assertEquals(Set.of(3L, 2L), counts);
        // Stats already present are kept beside the count.
        assertTrue(stats.stream().anyMatch(map -> Map.of("id", 0L).equals(map.get("nullCount"))), stats::toString);
        assertEquals(List.of(0L, 2L, 3L), live());
    }

    /**
     * Its stats kept, with {@code tightBounds} false: the bounds may cover the rows the vector deleted.
     */
    @Test
    void testAnAddWithNumRecordsKeepsItsStats() throws IOException {
        ok(WRITER.write(LOCAL, location(path()), rows(0, 1, 2)));
        final var before = new LinkedHashMap<Object, Object>((Map<?, ?>) ok(JSON.parse((String) add(0).get("stats"),
                true)));
        before.put("tightBounds", false);
        VectorRuleTests.vectors(path());
        ok(mutations().delete(id(id -> id == 1), null));
        assertEquals(JSON.write(before), add(2).get("stats"));
    }

    /**
     * The {@code add} of commit {@code version}.
     */
    private Map<?, ?> add(final long version) throws IOException {
        for (final var action : actions(path(), version)) {
            if (action.get("add") instanceof Map<?, ?> add) {
                return add;
            }
        }
        throw new AssertionError("no add action");
    }

    /**
     * Rewrites the {@code add} of commit {@code version} through {@code edit}.
     */
    private void strip(final long version, final Consumer<Map<String, Object>> edit)
            throws IOException {
        final var file = path().resolve("_delta_log/" + Replay.name(version));
        final var lines = Files.readAllLines(file, StandardCharsets.UTF_8).stream().map(line -> {
            if (ok(JSON.parse(line, true)) instanceof Map<?, ?> action && action.get("add") instanceof Map<?, ?> add) {
                @SuppressWarnings("unchecked")
                final var copy = new LinkedHashMap<>((Map<String, Object>) add);
                edit.accept(copy);
                return JSON.write(Map.of("add", copy));
            }
            return line;
        }).toList();
        Files.writeString(file, String.join("\n", lines) + "\n", StandardCharsets.UTF_8);
    }

    @Test
    void testExistsAndSchemaOfAMissingTableAreMissing() {
        failsWith(mutations().exists(), Kind.MISSING);
        failsWith(mutations().schema(), Kind.MISSING);
    }

    @Test
    void testInsertIntoAMissingTableCreatesIt() {
        assertEquals(OptionalLong.of(0), ok(mutations().insert(rows(0, 1))));
        assertEquals(List.of(0L, 1L), live());
        assertEquals(rows(0).schema(), ok(mutations().schema()));
    }

    @Test
    void testInsertAppendsWithTheTablePartitioning() {
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL, location(path()),
                rows(0, 1)));
        final Mutations mutations = mutations();
        assertEquals(rows(0).schema(), ok(mutations.schema()));
        assertEquals(OptionalLong.of(1), ok(mutations.insert(rows(2, 3))));
        assertEquals(List.of(0L, 1L, 2L, 3L), live());
        final var snapshot = ok(new DeltaLog(LOCAL, location(path())).snapshot(null, null));
        assertTrue(snapshot.files().stream().allMatch(file -> file.partitions().containsKey("p")));
        assertNull(snapshot.files().getFirst().vector());
    }

    /**
     * Selective deletes over many files with vectors stay correct, one bitmap held at a time: twenty files, a DELETE
     * of a row in each, then an SQL DELETE matching rows of two files only.
     */
    @Test
    void testSelectiveDeletesOverManyFilesWithVectorsStayCorrectOneBitmapHeldAtATime() {
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("name", DataType.STRING)));
        for (var file = 0; file < 20; file++) {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 10; i++) {
                rows.add(row("id", (long) (file * 10 + i), "name", "n"));
            }
            ok(WRITER.write(LOCAL, location(path()), table(schema, rows)));
        }
        ok(mutations().delete(id(id -> id % 10 == 0), null));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
            ok(engine.execute("DELETE FROM '" + path() + "' WHERE id IN (11, 191)"));
        }
        final var expected = new ArrayList<Long>();
        for (var id = 0L; id < 200; id++) {
            if (id % 10 != 0 && id != 11 && id != 191) {
                expected.add(id);
            }
        }
        assertEquals(expected, live());
    }

    @Nested
    class SQLDML {

        @Test
        void testDeltaMutationsDeleteRemovesTheMatchedRows() {
            ok(WRITER.write(LOCAL, location(path()), ids(0, 1, 2, 3)));
            final var mutations = ok(Formats.installed().mutations(LOCAL, location(path()), Context.empty()));
            assertInstanceOf(DeltaMutations.class, mutations);
            assertEquals(true, ok(mutations.exists()));
            assertEquals(OptionalLong.of(1), ok(mutations.delete(id(id -> id % 2 == 1), null)));
            assertEquals(List.of(0L, 2L), live());
            // Nothing matched: no commit.
            assertEquals(OptionalLong.empty(), ok(ok(Formats.installed().mutations(LOCAL, location(path()),
                    Context.empty())).delete(rows -> BoolColumn.of("none", Collections.nCopies(rows.size(), false)),
                            null)));
        }

        @Test
        void testDeltaMutationsDeleteReportsAMissingTableAsAnErr() {
            final var mutations = ok(Formats.installed().mutations(LOCAL, location(path()), Context.empty()));
            final var error = failsWith(mutations.delete(id(id -> true), null), Kind.MISSING);
            assertTrue(error.message().contains("Not a Delta table"), error.message());
        }
    }

    @Nested
    class BatchDELETE {

        @Test
        void testAWhereIsCalledOnceForEachLiveRow() {
            ok(WRITER.write(LOCAL, location(path()), rows(LongStream.range(0, 10).toArray())));
            ok(WRITER.write(LOCAL, location(path()), rows(10, 11)));
            assertEquals(OptionalLong.of(2), ok(mutations().delete(id(id -> id < 3), null)));
            final var calls = new int[1];
            final var seen = new ArrayList<Long>();
            final var version = ok(mutations().delete(chunk -> {
                calls[0] += chunk.size();
                final var answers = new ArrayList<Boolean>();
                for (final var value : chunk.column("id").value().orElseThrow().values()) {
                    seen.add((Long) value);
                    answers.add((Long) value % 2 == 0);
                }
                return BoolColumn.of("where", answers);
            }, null));
            assertEquals(OptionalLong.of(3), version);
            assertEquals(9, calls[0]);
            assertEquals(List.of(3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L), seen.stream().sorted().toList());
            assertEquals(List.of(3L, 5L, 7L, 9L, 11L), live());
        }

        @Test
        void testAChunkCarriesTheTableSchemaPartitionColumnsIncluded() {
            ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("p")).build()).write(LOCAL,
                    location(path()), rows(0, 1, 2, 3, 4, 5)));
            final var names = new HashSet<String>();
            final var version = ok(mutations().delete(chunk -> {
                names.add(String.join(",", chunk.schema().names()));
                return BoolColumn.of("where", chunk.column("p").value().orElseThrow().values().stream()
                        .map(p -> p.equals(1L)).toList());
            }, null));
            assertEquals(OptionalLong.of(1), version);
            assertEquals(Set.of("id,name,p"), names);
            assertEquals(List.of(0L, 2L, 3L, 5L), live());
        }

        @Test
        void testNULLAndFALSEDoNotMatch() {
            ok(WRITER.write(LOCAL, location(path()), rows(0, 1, 2, 3)));
            assertEquals(OptionalLong.of(1), ok(mutations().delete(rows -> BoolColumn.of("where", rows.column("id")
                    .value().orElseThrow().values().stream().map(id -> id.equals(0L) ? Boolean.TRUE
                            : id.equals(1L) ? null : Boolean.FALSE)
                    .toList()), null)));
            assertEquals(List.of(1L, 2L, 3L), live());
            assertEquals(OptionalLong.empty(), ok(mutations().delete(rows -> BoolColumn.of("where",
                    Collections.nCopies(rows.size(), null)), null)));
        }

        @Test
        void testAWhereThatAnswersTheWrongNumberOfRowsCommitsNothing() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), rows(0, 1, 2)));
            final var before = files();
            failsWith(mutations().delete(rows -> BoolColumn.of("where", Collections.nCopies(rows.size() + 2, true)),
                    null), Kind.INVALID, "A Where gave 5 answers for 3 rows");
            assertEquals(List.of(0L, 1L, 2L), live());
            assertEquals(before, files());
        }
    }

    /**
     * Unexpected errors in a caller's callback are reported as an Err.
     */
    @Nested
    class UnexpectedErrorsAreReportedPreconditionsStillThrow {

        @Test
        void testAnErrorInACallerSuppliedPredicateIsAnErr() {
            ok(WRITER.write(LOCAL, location(path()), ids(1, 2)));
            final var error = failsWith(mutations().delete(rows -> {
                throw new IllegalStateException("predicate bug");
            }, null), Kind.INVALID);
            assertInstanceOf(IllegalStateException.class, error.cause());
        }

        /**
         * A setter that throws is an Err too, the files it staged removed.
         */
        @Test
        void testAnErrorInACallerSuppliedSetterIsAnErr() throws IOException {
            ok(WRITER.write(LOCAL, location(path()), rows(0, 1, 2)));
            final var before = files();
            final var error = failsWith(mutations().update(id(id -> id == 1), Map.of("p", rows -> {
                throw new IllegalStateException("setter bug");
            }), null), Kind.INVALID, "setter bug");
            assertInstanceOf(IllegalStateException.class, error.cause());
            assertEquals(List.of(0L, 1L, 2L), live());
            assertEquals(before, files());
        }
    }
}
