package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.scan.Reads;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TimeZone;

import static com.libdbm.bigdata.format.delta.DeleteTests.where;
import static com.libdbm.bigdata.format.delta.ReaderTests.add;
import static com.libdbm.bigdata.format.delta.ReaderTests.metadata;
import static com.libdbm.bigdata.format.delta.ReaderTests.parquet;
import static com.libdbm.bigdata.format.delta.ReaderTests.protocol;
import static com.libdbm.bigdata.format.delta.ReaderTests.read;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.format.delta.ReplayTests.ROOT;
import static com.libdbm.bigdata.format.delta.ReplayTests.commit;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A plain {@code timestamp} partition value is read at UTC whatever the
 * host's zone, on a read and in a mutation's partition-only predicate (a TIMESTAMP partition value is judged for
 * skipping at UTC too), and is written in UTC. Each test runs with the host zone set to
 * America/New_York, so the host-zone read fails on any machine. The unzoned text is the form delta-rs 1.6.0 writes
 * ({@code 2024-01-15 10:30:00.123456}, the UTC wall-clock time); the zoned text is the ISO-8601 form delta-spark
 * 4.0.0 writes by default ({@code spark.databricks.delta.write.utcTimestampPartitionValues}).
 */
@Timeout(60)
class TimestampPartitionTests {

    private static final Instant FIRST = Instant.parse("2024-01-15T10:30:00.123456Z");

    private static final Instant SECOND = Instant.parse("2024-01-15T12:00:00Z");

    private TimeZone zone;

    /**
     * Two files partitioned by a plain {@code timestamp} {@code ts}: id 1 at {@link #FIRST}, 2 at {@link #SECOND}.
     */
    private static MemoryStorage two() {
        final var storage = new MemoryStorage();
        final var data = schema(Field.of("id", DataType.INT64));
        parquet(storage, "a.parquet", table(data, List.of(row("id", 1L))));
        parquet(storage, "b.parquet", table(data, List.of(row("id", 2L))));
        final var schema = schema(Field.of("id", DataType.INT64), Field.of("ts", DataType.TIMESTAMP));
        commit(storage, 0, protocol(1, 2, null, null), metadata(schema, List.of("ts"), Map.of()),
                add("a.parquet", Map.of("ts", "2024-01-15 10:30:00.123456"), null),
                add("b.parquet", Map.of("ts", "2024-01-15T12:00:00.000000Z"), null));
        return storage;
    }

    @BeforeEach
    void setup() {
        zone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
    }

    @AfterEach
    void teardown() {
        TimeZone.setDefault(zone);
    }

    @Test
    void testAnUnzonedTimestampPartitionValueReadsAtUTC() {
        final var rows = read(two(), ScanOptions.defaults()).rows();
        assertEquals(Set.of(row("id", 1L, "ts", FIRST), row("id", 2L, "ts", SECOND)), Set.copyOf(rows));
    }

    @Test
    void testAPartitionOnlyDELETEMatchesTheValueAtUTC() {
        final var storage = two();
        final var mutations = new DeltaMutations(storage, ROOT, DeltaOptions.defaults());
        assertEquals(OptionalLong.of(1), ok(mutations.delete(where(row -> FIRST.equals(row.get("ts"))),
                new Reads(Set.of("ts"), RowFilter.compare("ts", FilterOp.EQ, FIRST)))));
        assertEquals(List.of(row("id", 2L, "ts", SECOND)), read(storage, ScanOptions.defaults()).rows());
    }

    @Test
    void testAWrittenTimestampPartitionValueIsUTCAndRoundTrips() {
        final var storage = new MemoryStorage();
        final var schema = schema(Field.of("id", DataType.INT64), Field.of("ts", DataType.TIMESTAMP));
        ok(new DeltaWriter(DeltaOptions.builder().partitions(List.of("ts")).build()).write(storage, ROOT,
                table(schema, List.of(row("id", 1L, "ts", FIRST)))));
        final var file = ok(new DeltaLog(storage, ROOT).snapshot(null, null)).files().getFirst();
        assertEquals(Map.of("ts", "2024-01-15T10:30:00.123456Z"), file.partitions());
        assertTrue(file.path().startsWith("ts%3D2024-01-15T10%253A30%253A00.123456Z/"), file.path());
        assertEquals(List.of(row("id", 1L, "ts", FIRST)), read(storage, ScanOptions.defaults()).rows());
    }
}
