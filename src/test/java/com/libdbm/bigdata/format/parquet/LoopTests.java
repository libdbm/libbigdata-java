package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One row-group loop and one reader of a group for {@code read} and {@code batches}, so {@code read} collects its
 * batches: a whole read makes the storage reads of its batches, no more, and gives the
 * table its batches give, flat or nested, at any {@link ParquetOptions#concurrency}; and it fails as its batches fail.
 */
@Timeout(60)
class LoopTests {

    private static final ScanOptions UNCAPPED = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private final AtomicInteger reads = new AtomicInteger();

    private final MemoryStorage storage = new MemoryStorage((operation, location) -> {
        if (operation == Fault.Operation.READ) {
            reads.incrementAndGet();
        }
        return Optional.empty();
    });

    @TempDir
    private Path directory;

    private static ParquetReader reader(final int concurrency) {
        return new ParquetReader(ParquetOptions.builder().concurrency(concurrency).build());
    }

    /**
     * {@code result} as text: the error's kind and message, or each column's name and values.
     */
    private static String describe(final Result<Table, ErrorDetails> result) {
        return switch (result) {
            case Err<Table, ErrorDetails>(var error) -> error.kind().name() + " " + error.message();
            case Ok<Table, ErrorDetails>(var table) -> {
                final var out = new StringBuilder(table.schema().names().toString());
                for (final var column : table.columns()) {
                    out.append('\n').append(column.name()).append(' ').append(column.values());
                }
                yield out.toString();
            }
        };
    }

    /**
     * The batches of {@code location} as one table, or their failure.
     */
    private static Result<Table, ErrorDetails> collected(final Storage storage, final Location location,
            final ScanOptions scan) {
        final var tables = new ArrayList<Table>();
        try (var batches = reader(1).batches(storage, location, 700, scan)) {
            for (final var batch : (Iterable<Result<Table, ErrorDetails>>) batches::iterator) {
                if (!batch.ok()) {
                    return batch;
                }
                tables.add(batch.value());
            }
        }
        return Table.concat(tables).map(table -> ok(Table.of("parquet_data", table.columns(), table.schema())));
    }

    /**
     * {@code count} rows of a long, a text and a double, in row groups of {@code rows}.
     */
    private Location flat(final String name, final int count, final int rows) {
        final var data = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("a", (long) i);
            row.put("b", "text " + i);
            row.put("c", i * 1.5);
            data.add(row);
        }
        return write(name, ok(Table.rows("t", data)), rows);
    }

    /**
     * {@code count} rows of {@code width} long columns, in row groups of {@code rows}.
     */
    private Location wide(final String name, final int count, final int width, final int rows) {
        final var data = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            final var row = new LinkedHashMap<String, Object>();
            for (var c = 0; c < width; c++) {
                row.put("c" + c, i % 11 == c % 11 ? null : (long) i * c);
            }
            data.add(row);
        }
        return write(name, ok(Table.rows("t", data)), rows);
    }

    /**
     * {@code count} rows of a list of longs, every seventh null, in row groups of {@code rows}.
     */
    private Location nested(final String name, final int count, final int rows) {
        final var tags = new ArrayList<Object>();
        for (var i = 0L; i < count; i++) {
            tags.add(i % 7 == 0 ? null : Written.list(i, i + 1, i % 3 == 0 ? null : i + 2));
        }
        return write(name, Written.nested(List.of(Written.tags("tags")), List.of(tags), true), rows);
    }

    private Location write(final String name, final Table table, final int rows) {
        final var location = ok(Location.parse("mem://b/" + name));
        ok(new ParquetWriter(ParquetOptions.builder().rows(rows).build()).write(storage, location, table));
        return location;
    }

    /**
     * The reads {@code body} makes.
     */
    private int counted(final Runnable body) {
        reads.set(0);
        body.run();
        return reads.get();
    }

    @Test
    void testAWholeReadMakesTheReadsOfItsBatches() {
        final var file = flat("x.parquet", 30_000, 15_000);
        final var nested = nested("n.parquet", 20_000, 5_000);
        final var projected = ScanOptions.builder().projection(List.of("a")).build();
        final var pruned = ScanOptions.builder().filter(RowFilter.compare("a", FilterOp.LT, 100L)).build();
        for (final var scan : List.of(UNCAPPED, projected, pruned)) {
            final var batched = counted(() -> ok(collected(storage, file, scan)));
            assertEquals(batched, counted(() -> ok(reader(1).read(storage, file, scan))));
            assertEquals(batched, counted(() -> ok(reader(4).read(storage, file, scan))));
        }
        final var batched = counted(() -> ok(collected(storage, nested, UNCAPPED)));
        assertTrue(batched > 1, "reads " + batched);
        assertEquals(batched, counted(() -> ok(reader(1).read(storage, nested, UNCAPPED))));
    }

    @Test
    void testANestedAndAWideReadAreTheirBatchesAtConcurrency1And4() {
        final var files = List.of(nested("n.parquet", 20_000, 3_000), wide("w.parquet", 6_000, 40, 1_000),
                flat("x.parquet", 10_000, 999));
        for (final var file : files) {
            for (final var scan : List.of(UNCAPPED, ScanOptions.defaults())) {
                final var expected = describe(collected(storage, file, scan));
                assertTrue(expected.length() > 1000, expected);
                assertEquals(expected, describe(reader(1).read(storage, file, scan)), file.path());
                assertEquals(expected, describe(reader(4).read(storage, file, scan)), file.path());
            }
        }
    }

    @Test
    void testAWholeReadFailsAsItsBatchesFail() {
        // Every row group and chunk declares three more values than its pages hold: the value-count checks of the
        // one path.
        final var local = new LocalStorage();
        for (final var source : List.of(Written.flat(), Written.ids(3000))) {
            final var path = directory.resolve("over-" + source.width() + ".parquet");
            final var location = Location.file(path.toString());
            ok(new ParquetWriter(ParquetOptions.builder().rows(1000).build()).write(local, location, source));
            Written.overstated(path, 3);
            final var expected = describe(collected(local, location, UNCAPPED));
            assertTrue(expected.startsWith("CORRUPT Parquet row group"), expected);
            for (final var concurrency : List.of(1, 4)) {
                assertEquals(expected, describe(reader(concurrency).read(local, location, UNCAPPED)));
            }
        }
    }
}
