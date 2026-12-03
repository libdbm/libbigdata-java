package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.sql.internal.spill.Session;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A frame registered with an engine (over CSV, and over Parquet where a test counts row groups or columns), the
 * shared {@code sql} function, and a frame's own {@code sql}.
 */
class RegisterTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static Table people() {
        return ok(Table.rows("p", List.of(row("id", 1L, "name", "Alice", "dept", "eng"),
                row("id", 2L, "name", "Bob", "dept", "eng"), row("id", 3L, "name", "Carol", "dept", "ops"))));
    }

    private static Table depts() {
        return ok(Table.rows("d", List.of(row("dept", "eng", "name", "Engineering"),
                row("dept", "ops", "name", "Operations"))));
    }

    // A frame runs SQL through the exported extension.
    @Test
    void testADataFrameRunsSQLThroughTheExportedExtension() {
        final var frame = DataFrame.of(ok(Table.rows("t", List.of(row("id", 1L), row("id", 2L)))));
        final var result = ok(frame.sql("SELECT COUNT(*) AS n FROM df"));
        assertEquals(List.of(row("n", 2L)), ok(result.execute()).rows());
    }

    @Nested
    class RegisteredDataFrames {

        @TempDir
        private Path directory;

        private Path wide;
        private SQLEngine engine;

        /**
         * The session directories under the default spill base.
         */
        private static Set<Path> sessions() throws IOException {
            final var base = Session.base();
            if (!Files.isDirectory(base)) {
                return new HashSet<>();
            }
            try (final var paths = Files.list(base)) {
                return paths.filter(path -> path.getFileName().toString().startsWith(Session.PREFIX))
                        .collect(Collectors.toSet());
            }
        }

        @BeforeEach
        void setup() throws IOException {
            // A wide file, as CSV: the format does not matter to these cases.
            wide = directory.resolve("wide.csv");
            Files.writeString(wide, "id,group,value\n" + IntStream.range(0, 1000)
                    .mapToObj(i -> i + ",g" + (i % 7) + "," + (i * 0.5)).collect(Collectors.joining("\n")) + "\n");
            engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        private DataFrame read() {
            return ok(DataFrame.read(Location.file(wide.toString()), CSVOptions.defaults()));
        }

        /**
         * The rows of each query over {@code frame} registered as {@code f}, and over the frame's materialized result
         * registered as {@code f} in another engine, agree in names, types and rows.
         */
        private void agree(final DataFrame frame, final List<String> queries) {
            ok(engine.register("f", frame));
            try (var other = ok(SQLEngine.open(EngineOptions.defaults()))) {
                ok(other.register("f", ok(frame.execute())));
                for (final var query : queries) {
                    final var actual = ok(engine.execute(query));
                    final var expected = ok(other.execute(query));
                    assertEquals(expected.schema().names(), actual.schema().names(), query);
                    assertEquals(expected.schema().fields().stream().map(Field::type).toList(),
                            actual.schema().fields().stream().map(Field::type).toList(), query);
                    assertEquals(expected.rows(), actual.rows(), query);
                }
            }
        }

        // Over CSV, which has no column counter: the file is rewritten between the two queries, so the second
        // reads it again.
        @Test
        void testAFrameQueriedTwiceReadsItsFileTwice() throws IOException {
            ok(engine.register("w", read()));
            assertEquals(List.of(row("n", 1000L)), ok(engine.execute("SELECT COUNT(*) AS n FROM w")).rows());
            Files.writeString(wide, "id,group,value\n1,g1,0.5\n2,g2,1.0\n");
            assertEquals(List.of(row("n", 2L)), ok(engine.execute("SELECT COUNT(*) AS n FROM w")).rows());
        }

        @Test
        void testAnInMemoryFrameAnswersAsItsMaterializedResult() {
            agree(DataFrame.of(people()).filter("id > 1").select(List.of("id", "name")), List.of(
                    "SELECT * FROM f ORDER BY id",
                    "SELECT x.name FROM f AS x WHERE x.id = 3",
                    "SELECT a.id, b.name FROM f a JOIN f b ON a.id = b.id ORDER BY a.id",
                    "SELECT COUNT(*) AS n FROM f"));
        }

        @Test
        void testAFileBackedFrameAnswersAsItsMaterializedResult() {
            agree(read().filter("id < 50").withColumn("twice", "value * 2"), List.of(
                    "SELECT * FROM f ORDER BY id",
                    "SELECT \"group\", SUM(twice) AS s FROM f GROUP BY \"group\" ORDER BY \"group\"",
                    "SELECT id FROM f WHERE id >= 45 ORDER BY id"));
        }

        @Test
        void testAJoinedFrameAnswersWithItsNumberedNames() {
            final var frame = DataFrame.of(people()).join(DataFrame.of(depts()), "dept");
            // The USING key first.
            assertEquals(List.of("dept", "id", "name", "name_1"), frame.columns().orElseThrow());
            agree(frame, List.of(
                    "SELECT * FROM f ORDER BY id",
                    "SELECT name, f.name_1 FROM f WHERE dept = 'ops'"));
        }

        @Test
        void testAnAggregatedFrameAnswersAsItsMaterializedResult() {
            agree(DataFrame.of(people()).groupBy(List.of("dept"))
                    .agg(DataFrame.Aggregate.of("id", "SUM")).orderBy("dept"),
                    List.of("SELECT * FROM f", "SELECT dept FROM f WHERE id > 3"));
        }

        @Test
        void testAFramesSourcesDoNotTakeOrShadowEngineNames() {
            ok(engine.register("p", ok(Table.rows("p", List.of(row("other", 7L))))));
            ok(engine.register("f", DataFrame.of(people()).select(List.of("id"))));
            assertEquals(List.of(row("other", 7L)), ok(engine.execute("SELECT * FROM p")).rows());
            assertEquals(List.of(row("id", 1L), row("id", 2L), row("id", 3L)),
                    ok(engine.execute("SELECT id FROM f ORDER BY id")).rows());
            failsWith(engine.execute("SELECT * FROM p1"), Kind.MISSING);
        }

        @Test
        void testAnInvalidFrameFailsAtRegistration() {
            failsWith(engine.register("f", DataFrame.of(people()).filter("missing > 1")), Kind.INVALID);
            // Nothing was registered.
            failsWith(engine.execute("SELECT * FROM f"), Kind.MISSING);
        }

        @Test
        void testAFrameWhoseFileGoesAwayFailsAtTheQuery() throws IOException {
            ok(engine.register("w", read()));
            Files.delete(wide);
            err(engine.execute("SELECT COUNT(*) AS n FROM w"));
        }

        @Test
        void testAnExplicitCapBoundsAResultReadFromTheFrame() {
            ok(engine.register("r", DataFrame.of(people()), ScanOptions.builder().maxRows(2L).build()));
            failsWith(engine.execute("SELECT * FROM r"), Kind.LIMIT);
            assertEquals(List.of(row("n", 3L)), ok(engine.execute("SELECT COUNT(*) AS n FROM r")).rows());
        }

        @Test
        void testAReadersCapBoundsAResultReadFromTheFrame() {
            final var frame = ok(DataFrame.read(new LocalStorage(), Location.file(wide.toString()),
                    CSVOptions.defaults(), ScanOptions.builder().maxRows(5L).build()));
            ok(engine.register("w", frame));
            failsWith(engine.execute("SELECT id FROM w"), Kind.LIMIT);
            assertEquals(List.of(row("n", 1000L)), ok(engine.execute("SELECT COUNT(*) AS n FROM w")).rows());
        }

        @Test
        void testARegisteredFrameReplacesATableOfTheName() {
            ok(engine.register("t", ok(Table.rows("t", List.of(row("other", 7L))))));
            ok(engine.register("t", DataFrame.of(people()).select(List.of("id"))));
            assertEquals(List.of(row("n", 3L)), ok(engine.execute("SELECT COUNT(*) AS n FROM t")).rows());
        }

        @Test
        void testFrameRegisterAndEngineRegisterAgree() {
            final var frame = DataFrame.of(people()).filter("id > 1");
            final var caps = ScanOptions.builder().maxRows(1L).build();
            ok(engine.register("a", frame));
            ok(frame.register(engine, "b"));
            ok(engine.register("c", frame, caps));
            ok(frame.register(engine, "d", caps));
            assertEquals(ok(engine.execute("SELECT * FROM a ORDER BY id")).rows(),
                    ok(engine.execute("SELECT * FROM b ORDER BY id")).rows());
            assertEquals(failsWith(engine.execute("SELECT * FROM c"), Kind.LIMIT).message(),
                    failsWith(engine.execute("SELECT * FROM d"), Kind.LIMIT).message());
            final var invalid = DataFrame.of(people()).filter("missing > 1");
            assertEquals(failsWith(engine.register("e", invalid), Kind.INVALID).message(),
                    failsWith(invalid.register(engine, "e"), Kind.INVALID).message());
        }

        @Test
        void testDfSqlRunsAQueryOverTheFrame() {
            final var frame = read().filter("id >= 900");
            assertEquals(100L, ok(ok(frame.sql("SELECT id FROM df")).count()));
            assertEquals(List.of(row("n", 3L)),
                    ok(ok(DataFrame.of(people()).sql("SELECT COUNT(*) AS n FROM people", "people")).execute()).rows());
            failsWith(DataFrame.of(people()).sql("SELECT * FROM nowhere"), Kind.MISSING);
            failsWith(DataFrame.of(people()).filter("missing > 1").sql("SELECT * FROM df"), Kind.INVALID);
        }

        /**
         * The spill base is moved under the test's own directory while it runs: the default base is shared by every
         * JVM on the machine, so a session another run opened meanwhile would read as one left open here.
         */
        @Test
        void testDfSqlClosesItsEngine() throws IOException {
            final var temporary = System.getProperty("java.io.tmpdir");
            System.setProperty("java.io.tmpdir", directory.toString());
            try {
                final var before = sessions();
                ok(DataFrame.of(people()).sql("SELECT * FROM df"));
                failsWith(DataFrame.of(people()).sql("SELECT * FROM nowhere"), Kind.MISSING);
                final var after = sessions();
                after.removeAll(before);
                assertEquals(Set.of(), after);
            } finally {
                System.setProperty("java.io.tmpdir", temporary);
            }
        }
    }

    /**
     * Registered frames that count Parquet row groups or columns, over a wide Parquet file:
     * 1000 rows in 10 row groups, {@code id} ascending, so {@code id >= 900} prunes 9. The counters are read as
     * deltas.
     */
    @Nested
    class RegisteredDataFramesOverParquet {

        @TempDir
        private Path directory;

        private Location wide;
        private SQLEngine engine;

        @BeforeEach
        void setup() {
            wide = Location.file(directory.resolve("wide.parquet").toString());
            final var rows = IntStream.range(0, 1000).mapToObj(i -> row("id", (long) i, "group", "g" + i % 7,
                    "value", i * 0.5)).toList();
            ok(DataFrame.of(ok(Table.rows("wide", rows))).write(wide, ParquetOptions.builder().rows(100).build()));
            engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
        }

        @AfterEach
        void teardown() {
            engine.close();
        }

        private DataFrame read() {
            return ok(DataFrame.read(wide, ParquetOptions.defaults()));
        }

        @Test
        void testAWHEREOnAFileBackedFramePrunesRowGroupsAndColumns() {
            final var pruned = Counters.current().pruned.get();
            final var columns = Counters.current().columns.get();
            final var direct = ok(engine.execute("SELECT id FROM '" + wide.path() + "' WHERE id >= 900"));
            final var read = Counters.current().columns.get() - columns;
            assertEquals(9, Counters.current().pruned.get() - pruned);
            ok(engine.register("w", read()));
            final var start = Counters.current().pruned.get();
            final var middle = Counters.current().columns.get();
            final var result = ok(engine.execute("SELECT id FROM w WHERE id >= 900"));
            assertEquals(direct.rows(), result.rows());
            assertEquals(9, Counters.current().pruned.get() - start, "row groups");
            assertEquals(read, Counters.current().columns.get() - middle, "columns read");
        }

        @Test
        void testAFramesOwnFilterPrunesWhenAQueryReadsIt() {
            ok(engine.register("w", read().filter("id >= 900")));
            final var pruned = Counters.current().pruned.get();
            assertEquals(100, ok(engine.execute("SELECT id, value FROM w")).size());
            assertEquals(9, Counters.current().pruned.get() - pruned);
        }

        @Test
        void testDfSqlOverAFileBackedFramePrunes() {
            final var frame = read();
            final var pruned = Counters.current().pruned.get();
            assertEquals(100L, ok(ok(frame.sql("SELECT id FROM df WHERE id >= 900")).count()));
            assertEquals(9, Counters.current().pruned.get() - pruned);
        }

        @Test
        void testAFrameQueriedTwiceReadsItsFileTwice() {
            ok(engine.register("w", read()));
            final var start = Counters.current().columns.get();
            ok(engine.execute("SELECT COUNT(*) AS n FROM w"));
            final var once = Counters.current().columns.get() - start;
            assertTrue(once > 0);
            ok(engine.execute("SELECT COUNT(*) AS n FROM w"));
            assertEquals(2 * once, Counters.current().columns.get() - start);
        }
    }

    @Nested
    class SharedSQLFunction {

        @Test
        void testRunsAQueryAndReportsAFailureAsAnErr() {
            final var table = ok(ok(SQLEngine.shared()).execute("SELECT 1 AS x"));
            assertEquals(List.of(1L), table.column("x").value().orElseThrow().values());
            failsWith(ok(SQLEngine.shared()).execute("SELECT * FROM nowhere"), Kind.MISSING);
        }

        @Test
        void testTheSharedEngineIsOpenedOnceAndOutlivesClose() {
            final var engine = ok(SQLEngine.shared());
            assertSame(engine, ok(SQLEngine.shared()));
            engine.close();
            ok(engine.dispose(Duration.ZERO));
            assertEquals(List.of(1L), ok(engine.execute("SELECT 1 AS x")).column("x").value().orElseThrow().values());
        }
    }
}
