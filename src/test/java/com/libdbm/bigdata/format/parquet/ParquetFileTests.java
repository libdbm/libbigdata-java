package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link ParquetFile}: a file opened once, its row groups listed from the footer, and the footer's key/value pairs.
 * Storage calls are counted through a {@link Fault} that injects nothing.
 */
class ParquetFileTests {

    private static final Location FILE = Location.parse("mem://test/file.parquet").value();

    private final AtomicInteger opens = new AtomicInteger();
    private final AtomicInteger reads = new AtomicInteger();

    private MemoryStorage storage;

    /**
     * {@code count} rows of {@code id} 0 to count - 1 and {@code name} "n" + id.
     */
    private static Table rows(final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", (long) i);
            row.put("name", "n" + i);
            row.put("score", i * 0.5);
            rows.add(row);
        }
        return ok(Table.rows("t", rows));
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage((operation, location) -> {
            if (operation == Fault.Operation.OPEN) {
                opens.incrementAndGet();
            } else if (operation == Fault.Operation.READ) {
                reads.incrementAndGet();
            }
            return Optional.empty();
        });
        final var options = ParquetOptions.builder().rows(1000).build();
        ok(new ParquetWriter(options).write(storage, FILE, rows(3000)));
        opens.set(0);
        reads.set(0);
    }

    private ParquetFile open() {
        return ok(ParquetFile.open(storage, FILE, ParquetOptions.defaults()));
    }

    @Test
    void testAnEmptySelectionHasTheColumnClassesOfARow() {
        final var typed = Location.parse("mem://test/typed.parquet").value();
        // Enough rows for several pages, so a selection of none skips every page by the offset index.
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 100_000; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", (long) i);
            row.put("key", UUID.nameUUIDFromBytes(Long.toString(i).getBytes(StandardCharsets.UTF_8)));
            row.put("name", "n" + i);
            row.put("maybe", i % 2 == 0 ? null : i);
            row.put("tags", List.of("a" + i, "b"));
            row.put("at", Instant.ofEpochSecond(i));
            rows.add(row);
        }
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, typed, ok(Table.rows("t", rows))));
        // Each column alone, and all together: a list column is read whole, which would hide the others.
        final var columns = List.of("id", "key", "name", "maybe", "tags", "at");
        try (var file = ok(ParquetFile.open(storage, typed, ParquetOptions.defaults()))) {
            for (final var names : Stream.concat(columns.stream().map(List::of), Stream.of(columns)).toList()) {
                final var one = ok(file.read(0, names, new int[]{0}));
                final var none = ok(file.read(0, names, new int[0]));
                assertEquals(0, none.size());
                assertEquals(one.schema(), none.schema());
                for (var i = 0; i < names.size(); i++) {
                    assertEquals(one.columns().get(i).getClass(), none.columns().get(i).getClass(), names.get(i));
                }
            }
        }
    }

    @Test
    void testGroups() {
        try (var file = open()) {
            assertEquals(3000, file.rows());
            final var groups = file.groups();
            assertEquals(3, groups.size());
            for (var i = 0; i < 3; i++) {
                final var group = groups.get(i);
                assertEquals(i, group.index());
                assertEquals(i * 1000L, group.first());
                assertEquals(1000, group.rows());
                assertTrue(group.offset() > 0);
                assertTrue(group.size() > 0);
                final var id = group.bounds().get("id");
                assertEquals((long) i * 1000, id.min());
                assertEquals((long) i * 1000 + 999, id.max());
                assertEquals(0L, id.nulls());
                assertTrue(group.bounds().containsKey("name"));
            }
            assertTrue(groups.get(1).offset() >= groups.get(0).offset() + groups.get(0).size());
        }
    }

    @Test
    void testSchema() {
        try (var file = open()) {
            assertEquals(List.of("id", "name", "score"), file.schema().names());
        }
    }

    @Test
    void testFiltered() {
        try (var file = open()) {
            final var filter = RowFilter.compare("id", FilterOp.GE, 1500L);
            final var kept = ok(file.groups(filter)).stream().map(ParquetFile.Group::index).toList();
            assertEquals(List.of(1, 2), kept);
            final var scanned = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, FILE,
                    ScanOptions.builder().filter(filter).build()));
            assertEquals(2000, scanned.size());
            assertEquals(List.of(), ok(file.groups(RowFilter.compare("id", FilterOp.LT, -1L))));
        }
    }

    @Test
    void testFilteredUnknown() {
        try (var file = open()) {
            failsWith(file.groups(RowFilter.compare("missing", FilterOp.EQ, 1L)), Kind.INVALID);
        }
    }

    @Test
    void testMetadata() {
        try (var file = open()) {
            assertEquals("libbigdata", file.metadata().get("writer"));
            assertTrue(file.metadata().containsKey("writer.version"));
            // With no metadata option, the writer's own pairs only.
            assertEquals(2, file.metadata().size());
        }
    }

    @Test
    void testWrittenMetadata() {
        final var options = ParquetOptions.builder().metadata(Map.of("app.version", "1", "app.name", "x")).build();
        final var location = Location.parse("mem://test/metadata.parquet").value();
        ok(new ParquetWriter(options).write(storage, location, rows(10)));
        try (var file = ok(ParquetFile.open(storage, location, ParquetOptions.defaults()))) {
            assertEquals("1", file.metadata().get("app.version"));
            assertEquals("x", file.metadata().get("app.name"));
            assertEquals("libbigdata", file.metadata().get("writer"));
            assertEquals(4, file.metadata().size());
        }
        // A key the writer sets is refused before anything is written.
        final var refused = Location.parse("mem://test/refused.parquet").value();
        failsWith(new ParquetWriter(ParquetOptions.builder().metadata(Map.of("writer", "me")).build())
                .write(storage, refused, rows(10)), Kind.INVALID, "ParquetOptions.metadata cannot set \"writer\"");
        assertEquals(Optional.empty(), ok(storage.stat(refused)));
    }

    @Test
    void testOneOpen() {
        try (var file = open()) {
            file.groups();
            file.schema();
            file.metadata();
            assertEquals(1, opens.get());
        }
    }

    @Test
    void testMissing() {
        final var missing = Location.parse("mem://test/missing.parquet").value();
        failsWith(ParquetFile.open(storage, missing, ParquetOptions.defaults()), Kind.MISSING);
    }

    @Test
    void testCorrupt() {
        final var bad = Location.parse("mem://test/bad.parquet").value();
        ok(storage.publish(bad, "not a parquet file at all".getBytes()));
        failsWith(ParquetFile.open(storage, bad, ParquetOptions.defaults()), Kind.CORRUPT);
    }

    @Test
    void testInvalidOptions() {
        final var options = ParquetOptions.builder().concurrency(0).build();
        failsWith(ParquetFile.open(storage, FILE, options), Kind.INVALID);
        assertEquals(0, opens.get());
    }

    @Test
    void testCloseTwice() {
        final var file = open();
        file.close();
        file.close();
        assertFalse(file.groups().isEmpty());
    }

    @Test
    void testRead() {
        try (var file = open()) {
            for (var group = 0; group < 3; group++) {
                final var table = ok(file.read(group, List.of("score", "id")));
                assertEquals(List.of("score", "id"), table.schema().names());
                assertEquals(1000, table.size());
                assertEquals((long) group * 1000, table.row(0).get("id"));
                assertEquals((long) group * 1000 + 999, table.row(999).get("id"));
                assertEquals(((long) group * 1000 + 999) * 0.5, table.row(999).get("score"));
            }
        }
    }

    @Test
    void testReadNested() {
        final var location = Location.parse("mem://test/nested.parquet").value();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(storage, location, Written.nestedStream(10)));
        try (var file = ok(ParquetFile.open(storage, location, ParquetOptions.defaults()))) {
            final var whole = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, location,
                    ScanOptions.defaults()));
            assertEquals(whole.rows(), ok(file.read(0, List.of("id", "tags"))).rows());
            assertEquals(List.of(whole.row(0), whole.row(2)), ok(file.read(0, List.of("id", "tags"),
                    new int[]{0, 2})).rows());
        }
    }

    @Test
    void testNoFooterReads() {
        try (var file = open()) {
            final var counters = new Counters();
            counters.measure(() -> {
                for (var i = 0; i < 100; i++) {
                    ok(file.read(i % 3, List.of("id")));
                }
                return null;
            });
            assertEquals(1, opens.get());
            assertEquals(0, counters.footers.get());
        }
    }

    @Test
    void testConcurrent() throws InterruptedException, ExecutionException {
        try (var file = open()) {
            final var serial = new ArrayList<List<Map<String, Object>>>();
            for (var group = 0; group < 3; group++) {
                serial.add(ok(file.read(group, List.of("id", "name"))).rows());
            }
            try (var pool = Executors.newFixedThreadPool(8)) {
                final var futures = new ArrayList<Future<List<Map<String, Object>>>>();
                for (var i = 0; i < 48; i++) {
                    final var group = i % 3;
                    futures.add(pool.submit(() -> ok(file.read(group, List.of("id", "name"))).rows()));
                }
                for (var i = 0; i < futures.size(); i++) {
                    assertEquals(serial.get(i % 3), futures.get(i).get());
                }
            }
        }
    }

    @Test
    void testReadInvalid() {
        try (var file = open()) {
            failsWith(file.read(3, List.of("id")), Kind.INVALID);
            failsWith(file.read(-1, List.of("id")), Kind.INVALID);
            failsWith(file.read(0, List.of()), Kind.INVALID);
            failsWith(file.read(0, List.of("missing")), Kind.INVALID);
            failsWith(file.read(0, List.of("id"), new int[]{2, 1}), Kind.INVALID);
            failsWith(file.read(0, List.of("id"), new int[]{1, 1}), Kind.INVALID);
            failsWith(file.read(0, List.of("id"), new int[]{1000}), Kind.INVALID);
            failsWith(file.read(0, List.of("id"), new int[]{-1}), Kind.INVALID);
        }
    }

    @Test
    void testReadClosed() {
        final var file = open();
        file.close();
        assertThrows(IllegalStateException.class, () -> file.read(0, List.of("id")));
    }

    @Test
    void testSelected() {
        try (var file = open()) {
            final var table = ok(file.read(2, List.of("name", "id"), new int[]{0, 5, 6, 7, 500, 999}));
            assertEquals(List.of("name", "id"), table.schema().names());
            final var ids = table.rows().stream().map(row -> row.get("id")).toList();
            assertEquals(List.of(2000L, 2005L, 2006L, 2007L, 2500L, 2999L), ids);
            assertEquals("n2500", table.row(4).get("name"));
            assertEquals(0, ok(file.read(2, List.of("id"), new int[0])).size());
        }
    }

    /**
     * One row group of 400,000 rows, the id column in four pages and the text column in at least as many; with and
     * without page indexes, a selection inside the id column's third page skips the pages around it when the indexes
     * are there, and none when they are not.
     */
    @Test
    void testSelectedPages() {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 400_000; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", (long) i);
            row.put("s", "v" + (1_000_000 + i));
            rows.add(row);
        }
        final var table = ok(Table.rows("t", rows));
        final var selection = new int[]{270_000, 270_001, 300_000};
        for (final var indexes : List.of(true, false)) {
            final var location = Location.parse("mem://test/pages-" + indexes + ".parquet").value();
            ok(new ParquetWriter(ParquetOptions.builder().rows(1_000_000).indexes(indexes).build()).write(storage,
                    location, table));
            try (var file = ok(ParquetFile.open(storage, location, ParquetOptions.defaults()))) {
                assertEquals(1, file.groups().size());
                final var counters = new Counters();
                final var read = counters.measure(() -> ok(file.read(0, List.of("id", "s"), selection)));
                assertEquals(List.of(270_000L, 270_001L, 300_000L),
                        read.rows().stream().map(row -> row.get("id")).toList(), "indexes " + indexes);
                assertEquals("v1300000", read.row(2).get("s"));
                // The id column's four pages less the one read, and as many or more of the text column's.
                if (indexes) {
                    assertTrue(counters.pages.get() >= 6, "skipped " + counters.pages.get());
                } else {
                    assertEquals(0, counters.pages.get());
                }
            }
        }
    }
}
