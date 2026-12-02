package com.libdbm.bigdata.format.iceberg;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.iceberg.internal.Transform;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static com.libdbm.bigdata.sql.Results.ok;

/**
 * Iceberg skips files by date, timestamp and decimal bounds, and projects a filter through its bucket, truncate, year,
 * month, day and hour partition fields: files skipped by bounds, and partition transforms pruning manifests. Files
 * read are counted by the Parquet footers parsed, manifests by the manifests opened. The Delta counterpart is
 * format.delta's {@code LakePruningTests}. Also: a {@code void} partition field proves nothing of its column.
 */
@Timeout(60)
class LakePruningTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("d",
            DataType.DATE), Field.of("ts", DataType.TIMESTAMP), Field.decimal("m", 10, 2)));

    private static final Instant START = Instant.parse("2024-01-01T00:00:00Z");

    @TempDir
    Path directory;

    /**
     * One row: its id, the day of {@code ts}, {@code ts} and {@code id} units.
     */
    private static Table at(final long id, final Instant ts) {
        return ok(Table.rows("t", List.of(Map.<String, Object>of("id", id, "d", ts.truncatedTo(ChronoUnit.DAYS),
                "ts", ts, "m", BigDecimal.valueOf(id * 100L, 2))), SCHEMA));
    }

    /**
     * A one-row table for day {@code day} of 2024, a timestamp at noon and {@code day} units.
     */
    private static Table day(final int day) {
        return at(day, START.plus(day - 1, ChronoUnit.DAYS).plus(12, ChronoUnit.HOURS));
    }

    private static void write(final Path path, final Table table) {
        ok(new IcebergWriter(IcebergOptions.defaults()).write(new LocalStorage(), Location.file(path.toString()),
                table));
    }

    private static Answer query(final String sql) {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var footers = Counters.current().footers.get();
            final var manifests = Counters.current().manifests.get();
            final var table = ok(engine.execute(sql));
            final var ids = new ArrayList<Long>();
            for (final var id : table.column("id").value().orElseThrow().values()) {
                ids.add((Long) id);
            }
            ids.sort(null);
            return new Answer(ids, Counters.current().footers.get() - footers,
                    Counters.current().manifests.get() - manifests);
        }
    }

    /**
     * A {@code void} partition field's value is NULL whatever its column holds, so a file without bounds of its own
     * (its rows all NaN) is kept for {@code IS NOT NULL}.
     */
    @Test
    void testAVoidPartitionFieldProvesNothingOfItsColumn() {
        final var path = directory.resolve("void");
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("x", DataType.FLOAT64)));
        write(path, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 1L, "x", 1.0)), schema)));
        Tables.respec(path, List.of(List.of("x", "void", "x_void")));
        write(path, ok(Table.rows("t", List.of(Map.<String, Object>of("id", 2L, "x", Double.NaN)), schema)));
        assertEquals(List.of(1L, 2L), query("SELECT id FROM '" + path + "' WHERE x IS NOT NULL").ids());
    }

    /**
     * The ids {@code sql} answers, in order, and the footers and manifests its run read.
     */
    private record Answer(List<Long> ids, long files, long manifests) {
    }

    @Nested
    class IcebergFilesSkippedByBounds {

        private Path path;

        @BeforeEach
        void setup() {
            path = directory.resolve("iceberg");
            for (final var day : List.of(1, 2, 3)) {
                write(path, day(day));
            }
        }

        @ParameterizedTest(name = "{0}")
        @CsvSource(delimiter = '|', value = {
                "d >= DATE '2024-01-03'|3",
                "ts < TIMESTAMP '2024-01-02 00:00:00'|1",
                "m = 2.00|2",
                "m > 2.50|3"})
        void testFilesSkippedByBounds(final String where, final long id) {
            final var answer = query("SELECT id FROM '" + path + "' WHERE " + where);
            assertEquals(List.of(id), answer.ids());
            assertEquals(1, answer.files(), "one of three files read");
        }
    }

    @Nested
    class IcebergPartitionTransformsPruneManifests {

        private Path path;

        /**
         * A table with one row, then {@code values} appended one per manifest under {@code transform} of
         * {@code column}.
         */
        private void build(final String column, final String transform, final List<Table> values) {
            path = directory.resolve("ice_" + transform.replaceAll("[^a-z0-9_]", "_"));
            write(path, values.getFirst());
            Tables.respec(path, List.of(List.of(column, transform, column + "_part")));
            for (final var table : values.subList(1, values.size())) {
                write(path, table);
            }
        }

        @ParameterizedTest(name = "{0} of a timestamp")
        @CsvSource({"hour,PT1H", "day,P1D", "month,P31D", "year,P366D"})
        void testTransformOfATimestamp(final String transform, final Duration step) {
            final var values = new ArrayList<Table>();
            for (var i = 0; i < 4; i++) {
                values.add(at(i, START.plus(step.multipliedBy(i))));
            }
            build("ts", transform, values);
            final var cut = START.plus(step.multipliedBy(3));
            final var answer = query("SELECT id FROM '" + path + "' WHERE ts >= TIMESTAMP '"
                    + cut.toString().replace('T', ' ').replace("Z", "") + "'");
            assertEquals(List.of(3L), answer.ids());
            // The unpartitioned first manifest has no summaries to judge; of the three partitioned ones only the last
            // can match.
            assertEquals(2, answer.manifests());
        }

        @Test
        void testTruncateOfAnInteger() {
            build("id", "truncate[10]", List.of(at(1, START), at(11, START), at(21, START), at(31, START)));
            final var answer = query("SELECT id FROM '" + path + "' WHERE id < 15");
            assertEquals(List.of(1L, 11L), answer.ids());
            assertEquals(2, answer.manifests());
        }

        @Test
        void testBucketOfAnIntegerForAnEquality() {
            final var bucket = Transform.parse("bucket[16]").orElseThrow();
            // Ids in distinct buckets, so one equality matches one manifest.
            final var ids = new ArrayList<Long>();
            final var seen = new HashSet<Object>();
            for (var id = 0L; ids.size() < 4; id++) {
                if (seen.add(bucket.apply(id, DataType.INT64))) {
                    ids.add(id);
                }
            }
            build("id", "bucket[16]", ids.stream().map(id -> at(id, START)).toList());
            final var answer = query("SELECT id FROM '" + path + "' WHERE id = " + ids.getLast());
            assertEquals(List.of(ids.getLast()), answer.ids());
            assertEquals(2, answer.manifests());
            // A range says nothing about a hash: every manifest is read.
            final var range = query("SELECT id FROM '" + path + "' WHERE id >= " + ids.getLast());
            assertTrue(range.ids().contains(ids.getLast()));
            assertEquals(4, range.manifests());
        }
    }
}
