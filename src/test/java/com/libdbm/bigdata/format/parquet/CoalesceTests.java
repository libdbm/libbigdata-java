package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.internal.reader.Budget;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A row group's column chunks read in merged ranges: adjacent chunks are one storage read, chunks farther apart than
 * {@link ParquetOptions#gap} are read apart, a merged read is split at {@link ParquetOptions#span}, and every file
 * reads the same with merging on and off. Reads are counted on a {@link MemoryStorage} whose fault counts them.
 */
@Timeout(120)
class CoalesceTests {

    private static final int COLUMNS = 11;

    private static final ScanOptions UNCAPPED = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private final AtomicInteger reads = new AtomicInteger();

    private final MemoryStorage storage = new MemoryStorage((operation, location) -> {
        if (operation == Fault.Operation.READ) {
            reads.incrementAndGet();
        }
        return Optional.empty();
    });

    private Location file;

    private List<String> names;

    /**
     * Three row groups of 11 INT64 columns of values that neither a dictionary nor a delta encoding shrinks,
     * uncompressed: each chunk about 40 KB, the first group well before the tail the footer's read holds.
     */
    @BeforeEach
    void setup() {
        file = ok(Location.parse("mem://c/wide.parquet"));
        names = IntStream.range(0, COLUMNS).mapToObj(column -> "c" + column).toList();
        final var random = new Random(7);
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < 15000; i++) {
            final var row = new LinkedHashMap<String, Object>();
            for (var column = 0; column < COLUMNS; column++) {
                row.put(names.get(column), random.nextLong());
            }
            rows.add(row);
        }
        ok(new ParquetWriter(ParquetOptions.builder().compression(ParquetCompression.NONE).rows(5000).build())
                .write(storage, file, ok(Table.rows("t", rows))));
    }

    /**
     * The storage reads of reading {@code columns} of the first row group under {@code options}, the file opened
     * first.
     */
    private int counted(final ParquetOptions options, final List<String> columns) {
        try (var parquet = ok(ParquetFile.open(storage, file, options))) {
            reads.set(0);
            assertEquals(5000, ok(parquet.read(0, columns)).size());
            return reads.get();
        }
    }

    @Test
    void testAdjacentColumnsAreOneRead() {
        assertEquals(1, counted(ParquetOptions.defaults(), names));
        assertEquals(COLUMNS, counted(ParquetOptions.builder().gap(-1).build(), names));
    }

    @Test
    void testColumnsFartherApartThanTheGapAreReadApart() {
        assertEquals(2, counted(ParquetOptions.defaults(), List.of("c0", "c10")));
        assertEquals(1, counted(ParquetOptions.builder().gap(1L << 20).build(), List.of("c0", "c10")));
    }

    @Test
    void testAMergedReadIsSplitAtTheSpan() {
        final long size;
        try (var parquet = ok(ParquetFile.open(storage, file, ParquetOptions.defaults()))) {
            size = parquet.groups().getFirst().size();
        }
        final var split = counted(ParquetOptions.builder().span(size / 2).build(), names);
        assertTrue(split > 1 && split < COLUMNS, "reads: " + split);
        // A page cap below the group bounds a merged read as the span does.
        final var capped = counted(ParquetOptions.builder().page(size / 2).build(), names);
        assertTrue(capped > 1 && capped < COLUMNS, "reads: " + capped);
    }

    @Test
    void testAMergedReadGivesItsBudgetBack() {
        // A budget that holds one group's merged read: reads under it, one after another, each merge every group, so
        // each gave back all it took.
        final var options = ParquetOptions.defaults();
        final var budget = new Budget(1L << 20);
        reads.set(0);
        assertEquals(15000, ok(Reader.read(storage, file, null, options, UNCAPPED, budget)).size());
        final var first = reads.get();
        assertTrue(first <= 4, "reads: " + first);
        for (var round = 0; round < 3; round++) {
            reads.set(0);
            assertEquals(15000, ok(Reader.read(storage, file, null, options, UNCAPPED, budget)).size());
            assertEquals(first, reads.get());
        }
    }

    @Test
    void testEveryReadPathGivesTheSameTables() {
        final var merged = ParquetOptions.defaults();
        final var apart = ParquetOptions.builder().gap(-1).build();
        assertEquals(ok(new ParquetReader(apart).read(storage, file, UNCAPPED)).rows(),
                ok(new ParquetReader(merged).read(storage, file, UNCAPPED)).rows());
        final var batched = new ArrayList<Map<String, Object>>();
        try (var batches = new ParquetReader(merged).batches(storage, file, 1000, ScanOptions.defaults())) {
            batches.forEach(batch -> batched.addAll(ok(batch).rows()));
        }
        assertEquals(ok(new ParquetReader(apart).read(storage, file, UNCAPPED)).rows(), batched);
    }

    /**
     * Whether two values are equal, arrays by content at any depth of lists and maps.
     */
    private static boolean equal(final Object left, final Object right) {
        if (left instanceof Map<?, ?> one && right instanceof Map<?, ?> two) {
            return one.size() == two.size() && one.entrySet().stream().allMatch(entry -> two.containsKey(entry.getKey())
                    && equal(entry.getValue(), two.get(entry.getKey())));
        }
        if (left instanceof List<?> one && right instanceof List<?> two) {
            return one.size() == two.size() && IntStream.range(0, one.size())
                    .allMatch(index -> equal(one.get(index), two.get(index)));
        }
        return Objects.deepEquals(left, right);
    }

    /**
     * Asserts {@code actual} holds {@code expected}'s schema and values, cell by cell, arrays by content.
     */
    private static void same(final Table expected, final Table actual, final Path path) {
        assertEquals(expected.schema(), actual.schema(), path::toString);
        assertEquals(expected.size(), actual.size(), path::toString);
        for (var column = 0; column < expected.columns().size(); column++) {
            final var want = expected.columns().get(column);
            final var got = actual.columns().get(column);
            for (var row = 0; row < expected.size(); row++) {
                if (!equal(want.value(row), got.value(row))) {
                    throw new AssertionError(path + ": column " + column + " row " + row + ": " + want.value(row)
                            + " against " + got.value(row));
                }
            }
        }
    }

    @Test
    void testEveryFixtureReadsTheSameMergedOrNot() throws IOException {
        final var local = new LocalStorage(false);
        final var merged = new ParquetReader(ParquetOptions.defaults());
        final var apart = new ParquetReader(ParquetOptions.builder().gap(-1).build());
        final List<Path> fixtures;
        try (var paths = Files.walk(Path.of("src/test/resources"))) {
            fixtures = paths.filter(path -> path.toString().endsWith(".parquet")).sorted().toList();
        }
        assertTrue(fixtures.size() > 100, "fixtures: " + fixtures.size());
        var compared = 0;
        for (final var path : fixtures) {
            final var location = Location.file(path.toAbsolutePath().toString());
            // Under the default caps, as the hostile fixtures (a struct bomb among them) are meant to be read.
            final var expected = apart.read(local, location, ScanOptions.defaults());
            final var actual = merged.read(local, location, ScanOptions.defaults());
            assertEquals(expected.ok(), actual.ok(), path::toString);
            if (expected.ok()) {
                same(expected.value(), actual.value(), path);
                compared++;
            } else {
                assertEquals(expected.error().kind(), actual.error().kind(), path::toString);
            }
        }
        assertTrue(compared > 100, "compared: " + compared);
    }
}
