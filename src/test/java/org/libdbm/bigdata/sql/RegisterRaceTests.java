package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.dataframe.DataFrame;
import org.libdbm.bigdata.format.csv.CSVOptions;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.Fault;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.MemoryStorage;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * {@link SQLEngine#register(String, Table)} waits for the statement in flight, as every other registration does:
 * DML reads a registered table, then registers its result under the engine lock,
 * so a register between the two, outside the lock, would be overwritten.
 */
@Timeout(30)
class RegisterRaceTests {

    private static Table ids(final long... values) {
        return ok(Table.rows("t", Arrays.stream(values).mapToObj(value -> Map.<String, Object>of("id",
                value)).toList()));
    }

    @Test
    void testARegisterDuringAnInsertIntoTheSameNameIsNotLost() throws Exception {
        final var armed = new AtomicBoolean();
        final var reading = new CountDownLatch(1);
        final var release = new CountDownLatch(1);
        // Holds the INSERT's read of its source, once armed, until released.
        final var storage = new MemoryStorage((operation, location) -> {
            if (operation == Fault.Operation.READ && armed.get()) {
                reading.countDown();
                try {
                    release.await();
                } catch (final InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
            }
            return Optional.empty();
        });
        final var at = ok(Location.parse("mem://b/src.csv"));
        ok(storage.put(at, "id\n9\n"));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).build()))) {
            ok(engine.register("t", ids(1)));
            ok(engine.register("src", ok(DataFrame.read(storage, at, CSVOptions.defaults(), ScanOptions.defaults()))));
            armed.set(true);
            final var insert = CompletableFuture.supplyAsync(() -> engine.execute("INSERT INTO t SELECT * FROM src"));
            assertTrue(reading.await(10, TimeUnit.SECONDS), "the INSERT never read its source");
            final var register = CompletableFuture.runAsync(() -> ok(engine.register("t", ids(5))));
            // The time a register takes when it does not wait for the INSERT.
            Thread.sleep(200);
            armed.set(false);
            release.countDown();
            ok(insert.get(10, TimeUnit.SECONDS));
            register.get(10, TimeUnit.SECONDS);
            assertEquals(List.of(Map.of("id", 5L)), ok(engine.execute("SELECT * FROM t")).rows());
        }
    }
}
