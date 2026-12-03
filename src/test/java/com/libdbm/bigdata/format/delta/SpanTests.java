package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A file with a deletion vector pruned by row group: each batch
 * carries its first row's place in the file, counting the groups pruned before it, and the vector is applied there.
 * A file of 1,000 rows in 10 row groups of 100, each id its row's position; each pruned read, whole (serial and with
 * its groups decoded ahead) and in batches of 30, 100 and 1,000 rows, gives the unpruned read's rows of the kept
 * groups, with the vector at the first, a middle and the last group, and a group pruned between two kept ones.
 */
@Timeout(60)
class SpanTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64),
            Field.of("v", DataType.STRING)));

    private static final Location ROOT = Location.parse("mem://b/t").value();

    private MemoryStorage storage;

    private static List<Long> ids(final Table table) {
        return table.column("id").value().orElseThrow().values().stream().map(Long.class::cast).sorted().toList();
    }

    /**
     * The ids {@code read} gives, checking it prunes {@code pruned} row groups.
     */
    private static List<Long> pruned(final long pruned, final Supplier<List<Long>> read) {
        final var before = Counters.current().pruned.get();
        final var ids = read.get();
        assertEquals(pruned, Counters.current().pruned.get() - before);
        return ids;
    }

    private static RowFilter compare(final FilterOp operation, final long value) {
        return RowFilter.compare("id", operation, value);
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        final var rows = new ArrayList<Map<String, Object>>();
        LongStream.range(0, 1000).forEach(id -> rows.add(row("id", id, "v", "v" + id)));
        final var options = DeltaOptions.builder().parquet(ParquetOptions.builder().rows(100).build()).build();
        ok(new DeltaWriter(options).write(storage, ROOT, table(SCHEMA, rows)));
        VectorRuleTests.vectors(storage, ROOT);
    }

    /**
     * Deletes the ids {@code deleted}, then reads the table with {@code filter}, which keeps the row groups
     * {@code kept}: every read gives the unpruned read's rows in those groups, and those are the groups' ids less the
     * deleted ones.
     */
    private void check(final Set<Long> deleted, final RowFilter filter, final Set<Integer> kept) {
        ok(DeleteTests.mutations(storage, ROOT).delete(id(deleted::contains), null));
        final var whole = ids(ok(new DeltaReader(DeltaOptions.defaults()).read(storage, ROOT,
                ScanOptions.defaults())));
        final var expected = whole.stream().filter(id -> kept.contains((int) (id / 100))).toList();
        assertEquals(LongStream.range(0, 1000).filter(id -> kept.contains((int) (id / 100)) && !deleted.contains(id))
                .boxed().toList(), expected);
        final var scan = ScanOptions.builder().filter(filter).build();
        final var count = 10 - kept.size();
        final var ahead = DeltaOptions.builder().parquet(ParquetOptions.builder().concurrency(4).build()).build();
        for (final var options : List.of(DeltaOptions.defaults(), ahead)) {
            assertEquals(expected, pruned(count, () -> ids(ok(new DeltaReader(options).read(storage, ROOT, scan)))));
        }
        for (final var size : List.of(30, 100, 1000)) {
            assertEquals(expected, pruned(count, () -> {
                try (var batches = new DeltaReader(DeltaOptions.defaults()).batches(storage, ROOT, size,
                        ScanOptions.builder().projection(List.of("id")).filter(filter).build())) {
                    return batches.flatMap(batch -> ok(batch).column("id").value().orElseThrow().values().stream())
                            .map(Long.class::cast).sorted().toList();
                }
            }));
        }
    }

    @Test
    void testAVectorInTheFirstGroup() {
        check(Set.of(0L, 50L, 99L), compare(FilterOp.LT, 100), Set.of(0));
    }

    @Test
    void testAVectorInAPrunedGroupBeforeTheKeptOne() {
        check(Set.of(0L, 50L, 99L, 950L), compare(FilterOp.GE, 900), Set.of(9));
    }

    @Test
    void testAVectorInAMiddleGroup() {
        check(Set.of(500L, 555L, 599L), RowFilter.and(List.of(compare(FilterOp.GE, 500), compare(FilterOp.LT, 600))),
                Set.of(5));
    }

    @Test
    void testAVectorInTheLastGroup() {
        check(Set.of(900L, 901L, 999L), compare(FilterOp.GE, 900), Set.of(9));
    }

    @Test
    void testAGroupPrunedBetweenTwoKeptOnes() {
        check(Set.of(10L, 150L, 250L, 299L), RowFilter.or(List.of(compare(FilterOp.LT, 100),
                RowFilter.and(List.of(compare(FilterOp.GE, 200), compare(FilterOp.LT, 300))))), Set.of(0, 2));
    }
}
