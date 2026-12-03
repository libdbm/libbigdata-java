package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.Measured;
import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.Results;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Parquet tests over more than a million rows: they check results at scale and log their timings, asserting no time.
 * They run only when asked ({@code RUN_PERF=1}). The table holds a sequential {@code id}, a key, an amount, a score
 * with about a tenth null, a category and a flag; only {@code id} is asserted on.
 */
class PerfTests {

    @RegisterExtension
    static final Measured MEASURED = new Measured();

    private static final Logger LOGGER = LoggerFactory.getLogger(PerfTests.class);

    private static final LocalStorage LOCAL = new LocalStorage();

    /**
     * The row count: past a million, across the 100,000-row row-group boundary.
     */
    private static final int ROWS = 1_200_000;

    @TempDir
    private Path directory;

    /**
     * The synthetic table of {@code rows} rows.
     */
    private static Table synth(final int rows) {
        final var random = new Random(42);
        final var id = new ArrayList<Long>(rows);
        final var key = new ArrayList<Long>(rows);
        final var amount = new ArrayList<Double>(rows);
        final var score = new ArrayList<Double>(rows);
        final var category = new ArrayList<String>(rows);
        final var flag = new ArrayList<Boolean>(rows);
        for (var i = 0; i < rows; i++) {
            id.add((long) i);
            key.add((long) random.nextInt(1000));
            amount.add(random.nextDouble() * 1000.0);
            score.add(random.nextInt(10) == 0 ? null : random.nextDouble() * 100.0);
            category.add("cat_" + random.nextInt(12));
            flag.add(random.nextBoolean());
        }
        return Written.table(List.of(Written.longs("id", DataType.INT64, id, false),
                Written.longs("key", DataType.INT64, key, false),
                ok(FloatColumn.of("amount", DataType.FLOAT64, amount, false)),
                ok(FloatColumn.of("score", DataType.FLOAT64, score, true)),
                ok(StringColumn.of("category", category, false)), ok(BoolColumn.of("flag", flag))),
                Field.of("id", DataType.INT64, false), Field.of("key", DataType.INT64, false),
                Field.of("amount", DataType.FLOAT64, false), Field.of("score", DataType.FLOAT64),
                Field.of("category", DataType.STRING, false), Field.of("flag", DataType.BOOLEAN));
    }

    private static long millis(final long start) {
        return (System.nanoTime() - start) / 1_000_000;
    }

    @BeforeEach
    void setup() {
        assumeTrue("1".equals(System.getenv("RUN_PERF")), "set RUN_PERF=1 to run the perf tests");
    }

    /**
     * The table written with the default options; its path.
     */
    private String parquet() {
        final var path = directory.resolve("fact.parquet").toString();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), synth(ROWS)));
        return path;
    }

    /**
     * A Parquet round trip and a pushed-down filter at over a million rows.
     */
    @Test
    void testParquetRoundTripAndPushdownAtOver1MRows() {
        final var write = System.nanoTime();
        final var path = parquet();
        LOGGER.info("parquet write: {}ms", millis(write));
        final var read = System.nanoTime();
        final var back = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, Location.file(path),
                ScanOptions.defaults()));
        assertEquals(ROWS, back.size());
        LOGGER.info("parquet read: {}ms", millis(read));
        // id is sequential, so a high-id filter prunes most row groups.
        final var pruned = Counters.current().pruned.get();
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            final var result = ok(engine.execute("SELECT COUNT(*) AS n FROM '" + path + "' WHERE id >= "
                    + (ROWS - 50000)));
            assertEquals(50000L, result.rows().getFirst().get("n"));
        }
        assertTrue(Counters.current().pruned.get() - pruned > 0);
        LOGGER.info("pushdown pruned {} row groups", Counters.current().pruned.get() - pruned);
    }

    /**
     * A streamed query over a Parquet file of over a million rows gives every row.
     */
    @Test
    void testExecuteStreamOverAnOver1MRowParquetStaysRowComplete() {
        final var path = parquet();
        final var start = System.nanoTime();
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()));
                var stream = engine.stream("SELECT id FROM '" + path + "'")) {
            assertEquals(ROWS, stream.map(Results::ok).mapToInt(Table::size).sum());
        }
        LOGGER.info("executeStream: {}ms", millis(start));
    }
}
