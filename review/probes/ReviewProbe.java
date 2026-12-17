import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.arrow.ArrowReader;
import com.libdbm.bigdata.format.arrow.ArrowWriter;
import com.libdbm.bigdata.format.parquet.ParquetFile;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Contrasts public query, reader and shutdown behavior on small in-memory inputs. */
class ReviewProbe {

    static void show(String name, Result<Table, ErrorDetails> r) {
        System.out.println(name + " " + (r.ok() ? r.value().size() + " " + r.value().schema().names()
                + " " + (r.value().isEmpty() ? "" : r.value().row(0)) : r.error()));
    }

    public static void main(String[] args) throws Exception {
        var opts = EngineOptions.builder().clock(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC)).build();
        try (var engine = SQLEngine.open(opts).value()) {
            var t = engine.execute("SELECT i AS id, i+1 AS n FROM range(100000) AS t(i)").value();
            show("SQL", engine.execute("SELECT current_timestamp AS stamp"));
            var f = DataFrame.of(t).limit(1).withColumn("stamp", "current_timestamp");
            show("Frame", f.execute(ScanOptions.defaults(), opts));
            try (var stream = f.stream(opts)) {
                show("Stream", stream.findFirst().orElseThrow());
            }
            var brief = EngineOptions.builder().timeout(Duration.ofMillis(1)).build();
            long start = System.nanoTime();
            show("Frame sort 1 ms", DataFrame.of(t).orderBy("id", false).execute(ScanOptions.defaults(), brief));
            System.out.println("elapsed ms " + (System.nanoTime() - start) / 1e6);
            var file = Location.parse("mem://review/t.parquet").value();
            var storage = new MemoryStorage();
            var arrow = ArrowOptions.defaults();
            var ipc = new ArrowWriter(arrow);
            var ar = new ArrowReader(arrow);
            var raw = ipc.bytes(t).value();
            var ipcFile = Location.parse("mem://review/t.arrow").value();
            ipc.write(storage, ipcFile, t).value();
            for (int limit : List.of(0, 1)) {
                var selected = ScanOptions.builder().limit(limit).build();
                show("Arrow bytes " + limit, ar.read(raw, selected));
                show("Arrow storage " + limit, ar.read(storage, ipcFile, selected));
            }
            var parquet = ParquetOptions.defaults();
            new ParquetWriter(parquet).write(storage, file, t).value();
            try (var open = ParquetFile.open(storage, file, parquet).value()) {
                for (int[] pick : List.of(new int[0], new int[]{0})) {
                    var column = open.read(0, List.of("id"), pick).value().column(0);
                    System.out.println("picked " + pick.length + " " + column.getClass().getSimpleName());
                }
            }
            var reader = new ParquetReader(parquet);
            for (int limit : List.of(0, 1)) {
                var scan = ScanOptions.builder().projection(List.of("n", "id")).limit(limit).build();
                show("limit " + limit, reader.read(storage, file, scan));
            }
        }
        try (var tiny = SQLEngine.open(EngineOptions.builder().memory(1L).strict(true).build()).value()) {
            var q = "SELECT i FROM range(100000) t(i) ORDER BY i DESC LIMIT 100";
            System.out.println(tiny.execute("EXPLAIN " + q).value().rows());
            show("strict top n", tiny.execute(q));
        }
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var block = new AtomicBoolean();
        var gate = new Clock() {
            public ZoneId getZone() {
                return ZoneOffset.UTC;
            }
            public Clock withZone(ZoneId zone) {
                return this;
            }
            public Instant instant() {
                if (block.get()) {
                    entered.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return Instant.EPOCH;
            }
        };
        try (var engine = SQLEngine.open(EngineOptions.builder().clock(gate).build()).value();
                var session = engine.session()) {
            session.execute("SELECT 1").value();
            block.set(true);
            var task = Thread.startVirtualThread(() -> session.execute("SELECT 2"));
            if (!entered.await(3, TimeUnit.SECONDS)) {
                release.countDown();
                throw new IllegalStateException("Session did not reach the clock");
            }
            var watchdog = Thread.startVirtualThread(() -> {
                try {
                    Thread.sleep(300);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                release.countDown();
            });
            try {
                long start = System.nanoTime();
                var result = engine.dispose(Duration.ofMillis(20));
                System.out.println(
                        "dispose 20 ms ok=" + result.ok() + " elapsed ms " + (System.nanoTime() - start) / 1e6);
            } finally {
                release.countDown();
                task.join();
                watchdog.join();
            }
        }
    }
}
