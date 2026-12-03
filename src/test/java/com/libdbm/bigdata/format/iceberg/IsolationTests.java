package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongPredicate;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A DELETE built on a head another writer moved on commits on the new head without planning again when every commit
 * since only appended rows its predicate does not match, as Iceberg's serializable isolation allows; an appended row it
 * matches is a conflict, and the statement runs again from the new head, so that row is deleted too, in each strategy;
 * five disjoint DELETEs beside three appenders all land. Also: a DELETE or a schema change since the scan runs the
 * statement again, as only appends leave a head it may commit on.
 */
@Timeout(120)
class IsolationTests {

    private static final LocalStorage STORAGE = new LocalStorage();
    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());

    private Path path;
    private Location at;

    private static Table rows(final List<Long> ids) {
        return ok(Table.rows("t", ids.stream().map(id -> Map.<String, Object>of("id", id)).toList()));
    }

    private static List<Long> range(final long count) {
        return LongStream.range(0, count).boxed().toList();
    }

    @BeforeEach
    void setup(@TempDir final Path directory) {
        path = directory.resolve("t");
        at = Location.file(path.toString());
    }

    private List<Object> ids() {
        final var ids = new ArrayList<Object>(ok(new IcebergReader(IcebergOptions.defaults()).read(STORAGE, at,
                ScanOptions.defaults())).column("id").value().orElseThrow().values());
        ids.sort(null);
        return ids;
    }

    /**
     * A DELETE of the rows {@code test} matches that, on its first call, commits an append of {@code appended}
     * first; the count of its calls on rows below 100, the ones the table started with.
     */
    private int race(final LongPredicate test, final List<Long> appended) {
        final var base = new AtomicInteger();
        final var first = new AtomicBoolean(true);
        ok(new IcebergMutations(STORAGE, at, IcebergOptions.defaults()).delete(chunk -> {
            final var values = chunk.column("id").value().orElseThrow().values().stream().map(Long.class::cast)
                    .toList();
            if (values.stream().anyMatch(id -> id < 100)) {
                base.incrementAndGet();
            }
            if (first.getAndSet(false)) {
                ok(WRITER.write(STORAGE, at, rows(appended)));
            }
            return BoolColumn.of("where", values.stream().map(test::test).toList());
        }, null));
        return base.get();
    }

    /**
     * Publishes the next metadata version of the table, {@code change} made to the newest, as another engine.
     */
    @SuppressWarnings("unchecked")
    private void evolve(final Consumer<Map<String, Object>> change) {
        try {
            final var metadata = new LinkedHashMap<>((Map<String, Object>) ok(JSON.parse(Files.readString(
                    Tables.latest(path)), true)));
            change.accept(metadata);
            Files.writeString(Tables.next(path), JSON.write(metadata));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private void table(final String mode) {
        ok(WRITER.write(STORAGE, at, rows(range(10))));
        Tables.properties(path, Map.of("write.delete.mode", mode));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"merge-on-read", "copy-on-write"})
    void testAnAppendItDoesNotMatchLeavesItStanding(final String mode) {
        table(mode);
        assertEquals(1, race(id -> id % 2 == 1 && id < 100, List.of(100L, 102L)));
        assertEquals(List.of(0L, 2L, 4L, 6L, 8L, 100L, 102L), ids());
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"merge-on-read", "copy-on-write"})
    void testAnAppendItMatchesRunsItAgain(final String mode) {
        table(mode);
        // The appended 101 is odd: deleting the odd rows must delete it.
        assertEquals(2, race(id -> id % 2 == 1, List.of(100L, 101L)));
        assertEquals(List.of(0L, 2L, 4L, 6L, 8L, 100L), ids());
    }

    @Test
    void testAnAppendIsCheckedByReadingItsOwnFilesAlone() {
        // Five files, of ids 0 to 9, 10 to 19, ... 40 to 49: a DELETE pruned to the last, racing one append.
        final Set<String> opened = ConcurrentHashMap.newKeySet();
        final Fault fault = (operation, location) -> {
            if (operation == Fault.Operation.OPEN && location.toString().endsWith(".parquet")) {
                opened.add(location.toString());
            }
            return Optional.empty();
        };
        final var memory = new MemoryStorage(fault);
        final var root = ok(Location.parse("mem://lake/t"));
        for (var start = 0L; start < 50; start += 10) {
            ok(WRITER.write(memory, root, rows(LongStream.range(start, start + 10).boxed().toList())));
        }
        final var first = new AtomicBoolean(true);
        final Set<String> scanned = ConcurrentHashMap.newKeySet();
        final var filter = new Reads(Set.of("id"), RowFilter.compare("id", FilterOp.GE, 40L));
        ok(new IcebergMutations(memory, root, IcebergOptions.defaults()).delete(chunk -> {
            final var values = chunk.column("id").value().orElseThrow().values().stream().map(Long.class::cast)
                    .toList();
            if (first.getAndSet(false)) {
                scanned.addAll(opened);
                ok(WRITER.write(memory, root, rows(List.of(100L, 102L))));
                opened.clear();
            }
            return BoolColumn.of("where", values.stream().map(id -> id >= 45 && id < 100).toList());
        }, filter));
        // After the append, the commit reads the appended file to check it, and none of the four the scan pruned: the
        // one file the scan read is opened again to write its deletes.
        assertEquals(1, scanned.size(), scanned.toString());
        opened.removeAll(scanned);
        assertEquals(1, opened.size(), opened.toString());
        final var left = ok(new IcebergReader(IcebergOptions.defaults()).read(memory, root, ScanOptions.defaults()))
                .column("id").value().orElseThrow().values().stream().map(Long.class::cast).sorted().toList();
        assertEquals(LongStream.concat(LongStream.range(0, 45), LongStream.of(100, 102)).boxed().toList(), left);
    }

    /**
     * A DELETE on a head another DELETE moved runs again, though the rows it removed are not the ones this
     * one matches: only appends leave a head this one may commit on.
     */
    @Test
    void testADeleteSinceRunsItAgain() {
        table("merge-on-read");
        final var base = new AtomicInteger();
        final var first = new AtomicBoolean(true);
        ok(new IcebergMutations(STORAGE, at, IcebergOptions.defaults()).delete(chunk -> {
            final var values = chunk.column("id").value().orElseThrow().values().stream().map(Long.class::cast)
                    .toList();
            base.incrementAndGet();
            if (first.getAndSet(false)) {
                ok(new IcebergMutations(STORAGE, at, IcebergOptions.defaults()).delete(other -> BoolColumn.of(
                        "where", other.column("id").value().orElseThrow().values().stream().map(id -> id.equals(0L))
                                .toList()),
                        null));
            }
            return BoolColumn.of("where", values.stream().map(id -> id == 9).toList());
        }, null));
        assertEquals(2, base.get());
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), ids());
    }

    /**
     * A DELETE whose table took another schema since its scan runs again.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testASchemaChangeSinceRunsItAgain() {
        table("merge-on-read");
        final var base = new AtomicInteger();
        final var first = new AtomicBoolean(true);
        ok(new IcebergMutations(STORAGE, at, IcebergOptions.defaults()).delete(chunk -> {
            final var values = chunk.column("id").value().orElseThrow().values().stream().map(Long.class::cast)
                    .toList();
            base.incrementAndGet();
            if (first.getAndSet(false)) {
                // Another engine's schema change, the same columns under a new schema id, and no snapshot.
                evolve(metadata -> {
                    final var schemas = new ArrayList<>((List<Map<String, Object>>) metadata.get("schemas"));
                    final var next = new LinkedHashMap<>(schemas.getLast());
                    next.put("schema-id", 1L);
                    schemas.add(next);
                    metadata.put("schemas", schemas);
                    metadata.put("current-schema-id", 1L);
                });
            }
            return BoolColumn.of("where", values.stream().map(id -> id == 9).toList());
        }, null));
        assertEquals(2, base.get());
        assertEquals(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L), ids());
    }

    /**
     * A copy-on-write DELETE whose manifest another engine's append merged away since its scan is CONFLICT, and runs
     * again: committing on the new head would list the rewritten manifest beside the merged one, the deleted row back
     * and another twice.
     */
    @Test
    void testAnAppendMergingTheManifestItRewritesRunsItAgain() {
        ok(WRITER.write(STORAGE, at, rows(List.of(0L, 1L))));
        ok(WRITER.write(STORAGE, at, rows(List.of(2L, 3L))));
        Tables.properties(path, Map.of("write.delete.mode", "copy-on-write"));
        final var first = new AtomicBoolean(true);
        final var outcome = new IcebergMutations(STORAGE, at, IcebergOptions.defaults()).delete(chunk -> {
            if (first.getAndSet(false)) {
                ok(WRITER.write(STORAGE, at, rows(List.of(10L))));
                Tables.merge(path);
            }
            return BoolColumn.of("where", chunk.column("id").value().orElseThrow().values().stream()
                    .map(id -> id.equals(1L)).toList());
        }, null);
        ok(outcome);
        assertEquals(List.of(0L, 2L, 3L, 10L), ids());
    }

    @Test
    void testFiveDisjointDeletesBesideThreeAppendersAllLand() throws Exception {
        ok(WRITER.write(STORAGE, at, rows(range(10))));
        final var tasks = new ArrayList<Callable<Result<?, ErrorDetails>>>();
        for (var d = 0L; d < 5; d++) {
            final var target = d;
            tasks.add(() -> new IcebergMutations(STORAGE, at, IcebergOptions.defaults()).delete(chunk -> BoolColumn
                    .of("where", chunk.column("id").value().orElseThrow().values().stream().map(id -> id.equals(target))
                            .toList()),
                    null));
        }
        for (var a = 0L; a < 3; a++) {
            final var id = 100 + a;
            tasks.add(() -> WRITER.write(STORAGE, at, rows(List.of(id))));
        }
        try (var executor = Executors.newFixedThreadPool(tasks.size())) {
            for (final Future<Result<?, ErrorDetails>> outcome : executor.invokeAll(tasks)) {
                ok(outcome.get());
            }
        }
        assertEquals(List.of(5L, 6L, 7L, 8L, 9L, 100L, 101L, 102L), ids());
    }
}
