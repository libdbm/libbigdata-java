package com.libdbm.bigdata.dataframe;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.spill.Session;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.dataframe.DataFrameTests.row;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code stream}: the execution policy reaching nested plans, the execution resources, the batches, the stream's
 * thread and its spill session.
 */
class StreamTests {

    @TempDir
    Path directory;

    @Test
    void testATerminalReadsTheStatementClock() {
        final var options = EngineOptions.builder().clock(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC)).build();
        final var frame = descending(3).limit(1).withColumn("stamp", "current_timestamp");
        assertEquals(Instant.EPOCH, ok(frame.execute(ScanOptions.defaults(), options)).rows().getFirst().get(
                "stamp"));
        try (var stream = frame.stream(options)) {
            assertEquals(Instant.EPOCH, ok(stream.findFirst().orElseThrow()).rows().getFirst().get("stamp"));
        }
    }

    @Test
    void testATerminalPastItsDeadlineIsATimeout() {
        final var brief = EngineOptions.builder().timeout(Duration.ofMillis(1)).build();
        failsWith(descending(100_000).orderBy("id", true).execute(ScanOptions.defaults(), brief), Kind.TIMEOUT);
    }

    @Test
    void testAStreamsDeadlineCountsFromTheCallAcrossPulls() throws InterruptedException {
        final var options = EngineOptions.builder().timeout(Duration.ofMillis(500)).build();
        try (var stream = descending(100_000).orderBy("id", true).stream(options)) {
            final var batches = stream.iterator();
            ok(batches.next());
            // Past the deadline between pulls: the next pull is not given a deadline of its own.
            Thread.sleep(600);
            failsWith(batches.next(), Kind.TIMEOUT);
        }
    }

    /**
     * A frame of one {@code id} column, {@code count} down to 1.
     */
    private static DataFrame descending(final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            rows.add(row("id", (long) (count - i)));
        }
        return ok(DataFrame.rows(rows));
    }

    /**
     * A frame of one {@code id} column, 0 to {@code count - 1}, and a second column {@code column}.
     */
    private static DataFrame frame(final int count, final String column) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            rows.add(row("id", (long) i, column, "x" + i));
        }
        return ok(DataFrame.rows(rows));
    }

    private static List<Integer> sizes(final Stream<Result<Table, ErrorDetails>> batches) {
        try (batches) {
            return batches.map(batch -> ok(batch).size()).toList();
        }
    }

    @Nested
    class ExecutionPolicyReachesNestedPlans {

        @Test
        void testExecuteStreamImposesNoCapOfItsOwn() {
            // The right side materializes about 5000 rows under no cap the stream did not ask for.
            final var sizes = sizes(frame(1, "l").join(frame(5000, "r").sample(1.0), "id").stream());
            assertEquals(1, sizes.stream().mapToInt(Integer::intValue).sum());
        }
    }

    @Nested
    class ExecutionResources {

        /**
         * The session directories under the default base.
         */
        private static Set<Path> sessions() throws IOException {
            if (!Files.isDirectory(Session.base())) {
                return Set.of();
            }
            try (var entries = Files.list(Session.base())) {
                return entries.filter(entry -> entry.getFileName().toString().startsWith(Session.PREFIX))
                        .collect(Collectors.toSet());
            }
        }

        /**
         * Wait until {@code thread} reads for no stream: it ended, or it waits, renamed, for the next worker.
         */
        private static void released(final Thread thread) throws InterruptedException {
            while (thread.isAlive() && thread.getName().equals("dataframe-stream")) {
                System.gc();
                thread.join(Duration.ofMillis(50));
            }
        }

        /**
         * The live threads a frame's stream reads on.
         */
        private static Set<Thread> streams() {
            return Thread.getAllStackTraces().keySet().stream()
                    .filter(thread -> thread.getName().equals("dataframe-stream")).collect(Collectors.toSet());
        }

        /**
         * Whether {@code session} holds a spill file.
         */
        private static boolean spilled(final Path session) {
            try (var files = Files.list(session)) {
                return files.anyMatch(file -> file.getFileName().toString().startsWith("spill-"));
            } catch (final IOException error) {
                return false;
            }
        }

        private static String read(final Path log) {
            try {
                return Files.readString(log);
            } catch (final IOException error) {
                return error.toString();
            }
        }

        /**
         * Read one batch of a spilling sort's stream and drop it unclosed.
         */
        private static void dropped() {
            final var options = EngineOptions.builder().threshold(1).build();
            ok(descending(20000).orderBy("id").stream(options).iterator().next());
        }

        @Test
        @Timeout(120)
        void testACrashMidSpillLeavesRunsOnlyInsideASessionDirectory() throws IOException, InterruptedException {
            // The orphan sweep reclaims only session directories, so a run left anywhere else would never go.
            final var java = ProcessHandle.current().info().command().orElseThrow();
            final var path = Stream.of(System.getProperty("java.class.path", ""),
                    System.getProperty("jdk.module.path", ""))
                    .flatMap(entries -> Arrays.stream(entries.split(File.pathSeparator)))
                    .filter(entry -> !entry.isEmpty()).collect(Collectors.joining(File.pathSeparator));
            final var temp = Files.createDirectory(directory.resolve("temp"));
            final var log = directory.resolve("log.txt");
            final var process = new ProcessBuilder(java, "-Djava.io.tmpdir=" + temp, "-cp", path,
                    Crash.class.getName()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
            assertEquals(3, process.waitFor(), () -> read(log));
            final List<Path> runs;
            try (var files = Files.walk(temp)) {
                runs = files.filter(Files::isRegularFile)
                        .filter(file -> file.getFileName().toString().startsWith("spill-")).toList();
            }
            assertFalse(runs.isEmpty(), "the sort did not spill");
            for (final var run : runs) {
                assertTrue(run.toString().contains("/" + Session.PREFIX), run::toString);
            }
        }

        @Test
        void testTheInputToSampleIsHeldUnderTheByteCap() {
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 5000; i++) {
                rows.add(row("id", (long) i));
            }
            final var options = EngineOptions.builder().maxMaterializedBytes(1024L).build();
            try (var batches = ok(DataFrame.rows(rows)).sample(0.5, 1L).stream(options)) {
                failsWith(batches.findFirst().orElseThrow(), Kind.LIMIT);
            }
        }

        // The stream's session holds its spill files and goes once the stream is closed.
        @Test
        void testAStreamSpillsInASessionOfItsOwnRemovedOnClose() throws IOException {
            final var before = sessions();
            final var options = EngineOptions.builder().threshold(1).build();
            final Set<Path> during;
            try (var batches = descending(20000).orderBy("id").stream(options)) {
                assertEquals(1L, ok(batches.iterator().next()).column("id").value().orElseThrow().value(0));
                // Only a session made since this test began and holding spill files: another test's stream, made
                // or collected meanwhile, cannot change what this one sees.
                during = sessions().stream().filter(session -> !before.contains(session))
                        .filter(ExecutionResources::spilled).collect(Collectors.toSet());
                assertEquals(1, during.size());
            }
            assertFalse(Files.exists(during.iterator().next()));
        }

        // A stream read to the end removes its session too.
        @Test
        void testAStreamReadToTheEndRemovesItsSession() throws IOException {
            final var before = sessions();
            final var options = EngineOptions.builder().threshold(1).build();
            final var iterator = descending(20000).orderBy("id").stream(options).iterator();
            var rows = ok(iterator.next()).size();
            // This stream's own session: made since the test began and holding its spill files, so another test's
            // stream, made or collected meanwhile, cannot change what this one sees.
            final var own = sessions().stream().filter(session -> !before.contains(session))
                    .filter(ExecutionResources::spilled).collect(Collectors.toSet());
            assertEquals(1, own.size());
            while (iterator.hasNext()) {
                rows += ok(iterator.next()).size();
            }
            assertEquals(20000, rows);
            assertFalse(Files.exists(own.iterator().next()));
        }

        // Every batch is read on one large-stack thread, which ends with the stream.
        @Test
        @Timeout(10)
        void testAStreamReadsEveryBatchOnOneThreadThatEndsWithIt() throws InterruptedException {
            final var before = streams();
            final Set<Thread> first;
            try (var batches = descending(5000).filter("id > 0").stream()) {
                final var iterator = batches.iterator();
                ok(iterator.next());
                first = streams().stream().filter(thread -> !before.contains(thread)).collect(Collectors.toSet());
                assertEquals(1, first.size());
                ok(iterator.next());
                assertEquals(first, streams().stream().filter(thread -> !before.contains(thread))
                        .collect(Collectors.toSet()));
            }
            released(first.iterator().next());
        }

        // A batch is read on the stream's large stack, not the reader's.
        @Test
        @Timeout(30)
        void testABatchOfADeeplyNestedExpressionIsReadOnALargeStack() throws InterruptedException {
            final var sum = String.join(" + ", Collections.nCopies(3800, "id"));
            final var parentheses = "(".repeat(256) + sum + ")".repeat(256);
            final var values = new AtomicReference<Result<Table, ErrorDetails>>();
            final var reader = Thread.ofPlatform().stackSize(256 << 10).start(() -> {
                try (var batches = descending(3).withColumn("x", parentheses).stream()) {
                    values.set(batches.findFirst().orElseThrow());
                }
            });
            reader.join();
            assertEquals(List.of(11400L, 7600L, 3800L), ok(values.get()).column("x").value().orElseThrow().values());
        }

        // A stream dropped unclosed ends its thread and removes its session once collected.
        @Test
        @Timeout(30)
        void testAStreamDroppedWithoutClosingEndsItsThreadOnceCollected() throws IOException, InterruptedException {
            final var before = sessions();
            final var threads = streams();
            dropped();
            final var thread = streams().stream().filter(found -> !threads.contains(found)).findFirst()
                    .orElseThrow();
            final var session = sessions().stream().filter(found -> !before.contains(found)).findFirst()
                    .orElseThrow();
            released(thread);
            assertFalse(Files.exists(session));
        }

        /**
         * A child process: spill a sort, then exit on the first batch without cleaning up, as a crash would.
         */
        static final class Crash {

            private Crash() {
            }

            /**
             * Stream a spilling sort and exit with 3 on its first batch.
             *
             * @param arguments none
             */
            static void main(final String[] arguments) {
                final var options = EngineOptions.builder().threshold(1).build();
                try (var batches = descending(20000).orderBy("id").stream(options)) {
                    batches.findFirst();
                    System.exit(3);
                }
            }
        }
    }

    @Nested
    class Batches {

        // A no-op frame is sliced into batches of 8,192 rows.
        @Test
        void testANoOpFrameIsSlicedIntoBatchesOf8192Rows() {
            final var batches = descending(20000).stream().map(batch -> ok(batch)).toList();
            assertEquals(List.of(8192, 8192, 3616), batches.stream().map(Table::size).toList());
            assertEquals(20000L, batches.getFirst().column("id").value().orElseThrow().value(0));
            assertEquals(1L, batches.getLast().column("id").value().orElseThrow().value(3615));
        }

        // An empty no-op frame yields its table.
        @Test
        void testAnEmptyNoOpFrameYieldsItsTable() {
            final var frame = DataFrame.of(Table.empty("dataframe", new Schema(List.of(Field.of("id", DataType.INT64,
                    false)))));
            final var batches = frame.stream().toList();
            assertEquals(1, batches.size());
            assertSame(ok(frame.execute()), ok(batches.getFirst()));
        }

        // An empty result is one empty table of the plan's schema.
        @Test
        void testAnEmptyResultIsOneEmptyTable() {
            final var batches = frame(10, "l").filter("id < 0").select(List.of("l")).stream().toList();
            assertEquals(1, batches.size());
            final var table = ok(batches.getFirst());
            assertEquals(0, table.size());
            assertEquals(List.of("l"), table.schema().names());
        }

        // A failure is one Err, which ends the stream.
        @Test
        void testAFailureIsOneErrThatEndsTheStream() {
            final var batches = frame(10, "l").filter("nope > 1").stream().toList();
            assertEquals(1, batches.size());
            failsWith(batches.getFirst(), Kind.INVALID, "nope");
        }

        // Each batch is named as a result is, a shared name numbered.
        @Test
        void testABatchIsNumberedAsAResultIs() {
            final var people = ok(ok(DataFrame.rows(List.of(row("id", 1L, "name", "a")))).execute());
            final var left = DataFrame.of(ok(Table.of("p", people.columns(), people.schema())));
            final var right = DataFrame.of(ok(Table.of("d", people.columns(), people.schema())));
            final var batches = left.join(right, "id").stream().toList();
            assertEquals(1, batches.size());
            assertEquals(ok(left.join(right, "id").execute()).schema().names(),
                    ok(batches.getFirst()).schema().names());
            assertEquals(List.of("id", "name", "name_1"), ok(batches.getFirst()).schema().names());
        }

        // A stream batches as its plan does, 1,024 rows a batch from a table scan.
        @Test
        void testAPlanStreamsInBatchesOfItsOperators() {
            assertEquals(List.of(1024, 1024, 952), sizes(descending(3000).filter("id > 0").stream()));
        }
    }
}
