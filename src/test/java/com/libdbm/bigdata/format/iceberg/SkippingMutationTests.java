package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.format.iceberg.internal.Planner;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.DEFAULTS;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.text;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mutations skipping files by {@code Reads}, bounds and the source key range. For a partition-only DELETE removing
 * whole files unread, the {@link Reads} SQL fills from {@code WHERE p = 1} and from no WHERE are given to
 * {@link IcebergMutations#delete}, as delta's {@code SkippingMutationTests}. Also: a mutation's partition cap is the
 * options' {@code maxPartitions}.
 */
@Timeout(60)
class SkippingMutationTests {

    private final Set<String> opened = ConcurrentHashMap.newKeySet();

    /**
     * Every open of a data file, repeats kept.
     */
    private final List<String> opens = Collections.synchronizedList(new ArrayList<>());

    private MemoryStorage memory;

    private Location table;

    @BeforeEach
    void setup() {
        opened.clear();
        final Fault fault = (operation, location) -> {
            final var path = location.toString();
            if (operation == Fault.Operation.OPEN && path.contains("/data/") && path.endsWith(".parquet")) {
                opened.add(path);
                opens.add(path);
            }
            return Optional.empty();
        };
        memory = new MemoryStorage(fault);
        table = Location.parse("mem://lake").value().child("t").value();
    }

    /**
     * Three appends, of ids 0 to 9, 10 to 19 and 20 to 29.
     */
    private void three(final String... partitions) {
        final var writer = new IcebergWriter(DEFAULTS.toBuilder().partitions(List.of(partitions)).build());
        for (final var start : List.of(0L, 10L, 20L)) {
            ok(writer.write(memory, table, rows(LongStream.range(start, start + 10).toArray())));
        }
        opened.clear();
        opens.clear();
    }

    // A filtered or projected read opens each data file once, its footer parsed from the open file.
    @Test
    void testAFilteredOrProjectedReadOpensEachDataFileOnce() {
        three();
        final var reader = new IcebergReader(DEFAULTS);
        final var filter = RowFilter.compare("id", FilterOp.GE, 5L);
        for (final var options : List.of(ScanOptions.builder().projection(List.of("name")).filter(filter).build(),
                ScanOptions.builder().filter(filter).build(),
                ScanOptions.builder().projection(List.of("name")).build())) {
            opens.clear();
            ok(reader.read(memory, table, options));
            assertEquals(3, Set.copyOf(opens).size(), opens.toString());
            assertEquals(3, opens.size(), opens.toString());
        }
        opens.clear();
        ok(reader.read(memory, table, ScanOptions.defaults()));
        assertEquals(3, opens.size(), opens.toString());
    }

    private IcebergMutations mutations() {
        return new IcebergMutations(memory, table, DEFAULTS);
    }

    /**
     * The live ids, sorted.
     */
    private List<Long> left() {
        return ok(new IcebergReader(DEFAULTS).read(memory, table, ScanOptions.defaults())).rows().stream()
                .map(row -> (Long) row.get("id")).sorted().toList();
    }

    // The partition cap of a mutation is the options' maxPartitions.
    @Test
    void testAnUPDATEWritingMorePartitionsThanTheOptionsAllowIsALimit() {
        three("p");
        final var capped = new IcebergMutations(memory, table, DEFAULTS.toBuilder().maxPartitions(2).build());
        // Rows 0, 1 and 2 are rewritten into three partitions.
        failsWith(capped.update(ids(id -> id < 3), Map.of("name", text("name", (rows, i) -> "x")), null), Kind.LIMIT,
                "this change would write rows to more than 2 partitions of " + table + "; a high-cardinality "
                        + "partition column produces many tiny files");
        assertEquals(LongStream.range(0, 30).boxed().toList(), left());
    }

    @Nested
    class Skipping {

        @Test
        void testASelectiveDELETEAndUPDATEOpenOnlyTheFilesTheBoundsAllow() {
            three();
            ok(mutations().delete(ids(id -> id >= 25), new Reads(Set.of("id"), RowFilter.compare("id", FilterOp.GE,
                    25L))));
            assertEquals(1, opened.size(), opened.toString());
            opened.clear();
            ok(mutations().update(ids(id -> id < 3), Map.of("name", text("name", (rows, i) -> "x")),
                    new Reads(Set.of("id"), RowFilter.compare("id", FilterOp.LT, 3L))));
            assertEquals(1, opened.size(), opened.toString());
            assertEquals(LongStream.range(0, 25).boxed().toList(), left());
        }

        @Test
        void testAPartitionOnlyDELETERemovesWholeFilesUnread() {
            three("p");
            // The reads SQL fills from WHERE p = 1.
            final Mutations.Where one = chunk -> {
                final var answers = new ArrayList<Boolean>();
                chunk.column("p").value().orElseThrow().values()
                        .forEach(p -> answers.add(p == null ? null : (Long) p == 1));
                return BoolColumn.of("where", answers);
            };
            ok(mutations().delete(one, new Reads(Set.of("p"), RowFilter.compare("p", FilterOp.EQ, 1L))));
            assertTrue(opened.isEmpty(), opened.toString());
            final var scan = Planner.plan(memory, table, ok(new IcebergReader(DEFAULTS).metadata(memory, table)),
                    DEFAULTS, null);
            assertTrue(scan.positions().isEmpty());
            assertEquals(LongStream.range(0, 30).filter(i -> i % 3 != 1).boxed().toList(), left());
            opened.clear();
            // The reads SQL fills from no WHERE.
            ok(mutations().delete(chunk -> BoolColumn.of("where", Collections.nCopies(chunk.size(), true)),
                    new Reads(Set.of(), null)));
            assertTrue(opened.isEmpty(), opened.toString());
            assertEquals(List.of(), left());
        }

        @Test
        void testMERGESkipsFilesOutsideTheSourceKeyRange() {
            three();
            ok(mutations().merge(rows(12, 15, 40), List.of("id"), Map.of("name", (target, source) -> text("name",
                    (rows, i) -> "m").apply(target)), false, true));
            assertEquals(2, opened.size(), opened.toString());
            assertEquals(LongStream.concat(LongStream.range(0, 30), LongStream.of(40)).boxed().toList(), left());
        }
    }
}
