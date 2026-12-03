package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.internal.Files;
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

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.delta.DeleteTests.id;
import static com.libdbm.bigdata.format.delta.DeleteTests.where;
import static com.libdbm.bigdata.format.delta.UpdateTests.text;
import static com.libdbm.bigdata.format.delta.UpdateTests.zoned;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mutations skipping files by {@code Reads} and stats, and a partition-only UPDATE. For a partition-only DELETE, which
 * removes whole files unread, the {@link Reads} SQL fills from {@code WHERE p = 1} and from no WHERE are given to
 * {@link DeltaMutations#delete}.
 */
@Timeout(60)
class SkippingMutationTests {

    private final Set<String> opened = ConcurrentHashMap.newKeySet();

    private MemoryStorage memory;

    private Location table;

    @BeforeEach
    void setup() {
        opened.clear();
        final Fault fault = (operation, location) -> {
            if (operation == Fault.Operation.OPEN && location.toString().endsWith(".parquet")) {
                opened.add(location.toString());
            }
            return Optional.empty();
        };
        memory = new MemoryStorage(fault);
        table = Location.parse("mem://lake").value().child("t").value();
    }

    /**
     * Three files, of ids 0 to 9, 10 to 19 and 20 to 29.
     */
    private void three(final List<String> partitions) {
        final var writer = new DeltaWriter(DeltaOptions.builder().partitions(partitions).build());
        for (final var start : List.of(0L, 10L, 20L)) {
            ok(writer.write(memory, table, zoned(LongStream.range(start, start + 10).toArray())));
        }
        opened.clear();
    }

    private DeltaMutations mutations() {
        return new DeltaMutations(memory, table, DeltaOptions.defaults());
    }

    /**
     * The live ids, sorted.
     */
    private List<Long> left() {
        return FixtureTests.ids(ok(new DeltaReader(DeltaOptions.defaults()).read(memory, table,
                ScanOptions.defaults())));
    }

    @Nested
    class Skipping {

        @Test
        void testASelectiveDELETEAndUPDATEOpenOnlyTheFilesTheStatsAllow() {
            three(List.of());
            final var reads = new Reads(Set.of("id"), RowFilter.compare("id", FilterOp.GE, 25L));
            assertEquals(OptionalLong.of(3), ok(mutations().delete(id(id -> id >= 25), reads)));
            assertEquals(1, opened.size(), opened.toString());
            opened.clear();
            ok(mutations().update(id(id -> id < 3), Map.of("name", text("name", "x")), new Reads(Set.of("id"),
                    RowFilter.compare("id", FilterOp.LT, 3L))));
            // The predicate pass and the rewrite each open the one file.
            assertEquals(1, opened.size(), opened.toString());
            assertEquals(LongStream.range(0, 25).boxed().toList(), left());
        }

        @Test
        void testAPartitionOnlyDELETERemovesWholeFilesUnread() {
            three(List.of("p"));
            final Mutations.Where one = where(row -> (Long) row.get("p") == 1L);
            ok(mutations().delete(one, new Reads(Set.of("p"), RowFilter.compare("p", FilterOp.EQ, 1L))));
            assertTrue(opened.isEmpty(), opened.toString());
            final var snapshot = ok(new DeltaLog(memory, table).snapshot(null, null));
            assertTrue(snapshot.files().stream().allMatch(file -> file.vector() == null));
            final var features = snapshot.protocol().orElseThrow().readerFeatures();
            assertFalse(features != null && features.contains("deletionVectors"));
            assertEquals(LongStream.range(0, 30).filter(i -> i % 3 != 1).boxed().toList(), left());
            // Without a WHERE, every file goes whole.
            opened.clear();
            ok(mutations().delete(where(row -> true), new Reads(Set.of(), null)));
            assertTrue(opened.isEmpty(), opened.toString());
            assertEquals(List.of(), left());
        }

        @Test
        void testMERGESkipsFilesOutsideTheSourceKeyRange() {
            three(List.of());
            ok(mutations().merge(zoned(12, 15, 40), List.of("id"), Map.of("name", (target, source) -> text("name",
                    "m").apply(target)), false, true));
            // The source keys run from 12 to 40, which rules out ids 0 to 9.
            assertEquals(2, opened.size(), opened.toString());
            assertEquals(31, left().size());
        }

        @Test
        void testAPartitionOnlyUPDATERewritesWholeFilesWithNoPredicatePass() {
            three(List.of("p"));
            final var asked = new AtomicInteger();
            final Mutations.Where one = rows -> {
                asked.addAndGet(rows.size());
                return where(row -> (Long) row.get("p") == 1L).apply(rows);
            };
            ok(mutations().update(one, Map.of("name", text("name", "x")), Reads.of("p")));
            // Once per file, on its partition values; the matched files are read only to be rewritten.
            assertEquals(9, asked.get());
            final var names = new TreeMap<Long, Object>();
            ok(new DeltaReader(DeltaOptions.defaults()).read(memory, table, ScanOptions.defaults())).rows()
                    .forEach(row -> names.put((Long) row.get("id"), row.get("name")));
            assertEquals(30, names.size());
            names.forEach((id, name) -> assertEquals(id % 3 == 1 ? "x" : "n" + id, name));
        }

        @Test
        void testMissingStatsKeepAFile() {
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false)));
            final var filter = RowFilter.compare("id", FilterOp.GE, 25L);
            assertTrue(Files.mayMatch(new Add("x.parquet", Map.of(), 0, 0, false, null, null), filter, schema));
            assertFalse(Files.mayMatch(new Add("x.parquet", Map.of(), 0, 0, false, "{\"numRecords\":10,"
                    + "\"minValues\":{\"id\":0},\"maxValues\":{\"id\":9},\"nullCount\":{\"id\":0}}", null), filter,
                    schema));
        }
    }
}
