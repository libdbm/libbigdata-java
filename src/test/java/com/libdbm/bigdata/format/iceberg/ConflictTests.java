package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Stores;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongFunction;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.DEFAULTS;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.mutations;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.plan;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.range;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.text;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.write;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mutations over tables another writer changed: an UPDATE in each mode over a Spark table with position and equality
 * deletes keeps every deleted row deleted, a mutation in each mode over files under two specs, and racing UPDATEs
 * that both land, on memory and local storage. Each statement's first Where waits until both have read the table, so
 * the race is certain.
 */
@Timeout(120)
class ConflictTests {

    @RegisterExtension
    final Stores stores = new Stores();
    private Path path;
    private Location root;

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        root = Location.file(path.toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"merge-on-read", "copy-on-write"})
    void testFilesUnderTwoSpecs(final String mode) {
        write(root, rows(range(6)), "p");
        Tables.respec(path, List.of(List.of("id", "bucket[4]", "id_bucket")));
        write(root, rows(6, 7, 8, 9, 10, 11));
        Tables.properties(path, Map.of("write.update.mode", mode, "write.delete.mode", mode));
        ok(mutations(root).update(ids(id -> id % 2 == 0), Map.of("name", text("name",
                (rows, i) -> "e" + rows.column("id").value().orElseThrow().value(i))), null));
        ok(mutations(root).delete(ids(id -> id % 3 == 0), null));
        assertEquals(List.of("1 n1 1", "10 e10 1", "11 n11 2", "2 e2 2", "4 e4 1", "5 n5 2", "7 n7 1", "8 e8 2"),
                DeleteTests.rows(root));
        final var scan = plan(root);
        for (final var delete : scan.positions()) {
            final var target = scan.data().stream().filter(data -> data.entry().file().path().equals(delete.entry()
                    .file().referenced())).findFirst().orElseThrow();
            assertEquals(target.spec(), delete.spec());
        }
        if (mode.equals("merge-on-read")) {
            final var specs = new HashSet<Integer>();
            scan.positions().forEach(delete -> specs.add(delete.spec()));
            assertEquals(Set.of(0, 1), specs);
        }
    }

    @ParameterizedTest
    @MethodSource(Stores.NAMES)
    void testRacingUpdatesBothLand(final String kind) {
        final var storage = stores.storage(kind);
        final var location = stores.root(kind).child("t").value();
        ok(new IcebergWriter(DEFAULTS).write(storage, location, rows(range(10))));
        final var calls = new AtomicInteger();
        // Each statement's first Where waits until both have read the table, so neither commits before the other
        // read it.
        final var barrier = new CyclicBarrier(2);
        final LongFunction<Mutations.Where> slow = half -> {
            final var first = new AtomicInteger();
            return chunk -> {
                calls.incrementAndGet();
                if (first.getAndIncrement() == 0) {
                    try {
                        barrier.await(30, TimeUnit.SECONDS);
                    } catch (final InterruptedException | BrokenBarrierException | TimeoutException error) {
                        throw new IllegalStateException(error);
                    }
                }
                return ids(id -> (half == 0) == (id < 5)).apply(chunk);
            };
        };
        final var outcomes = new ArrayList<CompletableFuture<Result<OptionalLong, ErrorDetails>>>();
        for (final var half : List.of(0L, 1L)) {
            outcomes.add(CompletableFuture.supplyAsync(() -> new IcebergMutations(storage, location, DEFAULTS).update(
                    slow.apply(half), Map.of("name", text("name", (rows, i) -> half == 0 ? "a" : "b")), null)));
        }
        for (final var outcome : outcomes) {
            ok(outcome.join());
        }
        // One lost the race and ran again from the new head.
        assertTrue(calls.get() > 2, "calls " + calls.get());
        final var read = ok(new IcebergReader(DEFAULTS).read(storage, location, ScanOptions.defaults()));
        final var names = new HashMap<Object, Object>();
        read.rows().forEach(row -> names.put(row.get("id"), row.get("name")));
        final var expected = new HashMap<Object, Object>();
        for (var i = 0L; i < 10; i++) {
            expected.put(i, i < 5 ? "a" : "b");
        }
        assertEquals(expected, names);
        assertEquals(10, read.size());
    }

    @Nested
    class Spark {

        private Path copy;
        private Location at;

        @BeforeEach
        void setup(@TempDir final Path directory) throws URISyntaxException {
            copy = directory.resolve("spark");
            at = Location.file(copy.toString());
            final var base = Path.of(Objects.requireNonNull(ConflictTests.class.getResource("README.md")).toURI())
                    .getParent();
            Tables.clone(base.resolve("spark_deletes"), copy);
        }

        @ParameterizedTest
        @ValueSource(strings = {"merge-on-read", "copy-on-write"})
        void testUpdateKeepsEveryDeletedRowDeleted(final String mode) {
            Tables.equality(copy, "id", List.of(4L));
            Tables.properties(copy, Map.of("write.update.mode", mode));
            final var before = plan(at).positions().size();
            ok(mutations(at).update(ids(id -> id < 6 || id == 10), Map.of("name", text("name",
                    (rows, i) -> "u" + rows.column("id").value().orElseThrow().value(i))), null));
            assertEquals(List.of("0 u0 0", "10 u10 1", "11 n11 2", "2 u2 2", "3 u3 0", "5 u5 2", "6 n6 0", "8 n8 2",
                    "9 n9 0"), DeleteTests.rows(at));
            final var after = plan(at).positions().size();
            if (mode.equals("copy-on-write")) {
                // The file holding 7 and 10 is rewritten, so the delete of 7 goes; the delete of 1 references a file
                // left alone, and stays.
                assertEquals(before - 1, after);
            } else {
                assertTrue(after > before);
            }
        }
    }
}
