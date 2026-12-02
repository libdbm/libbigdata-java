import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.libdbm.bigdata.core.Err;
import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Ok;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.avro.AvroOptions;
import org.libdbm.bigdata.format.avro.AvroReader;
import org.libdbm.bigdata.format.avro.AvroWriter;
import org.libdbm.bigdata.format.json.JSONOptions;
import org.libdbm.bigdata.format.json.JSONReader;
import org.libdbm.bigdata.format.json.JSONWriter;
import org.libdbm.bigdata.format.parquet.ParquetOptions;
import org.libdbm.bigdata.format.parquet.ParquetReader;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.sql.internal.physical.PhysicalTableScan;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The decoder timing: the harness's {@code big} rows, read from
 * {@code <dir>/big.parquet}, are written once by Java's own writers as {@code <dir>/big.avro} and
 * {@code <dir>/big.jsonl}; then each is read whole and in batches of the SQL engine's batch size, {@code --reps}
 * times (default 7), and the median of all but the first two is appended to the {@code --out} file with the rows read
 * and the machine's load before the runs, in Bench.java's line form.
 *
 * <pre>
 * java -cp target/classes:&lt;Maven class path&gt; bench/Decoders.java &lt;dir&gt; --out &lt;file&gt; [--reps N]
 * </pre>
 */
public final class Decoders {
    private static final Logger LOGGER = LoggerFactory.getLogger(Decoders.class);

    /** No caps, so a whole read takes the whole file. */
    private static final ScanOptions WHOLE = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private static final LocalStorage STORAGE = new LocalStorage();

    private Decoders() {
    }

    // The Avro and JSON lines files beside big.parquet, written from it when either is absent.
    static Result<Void, ErrorDetails> prepare(final Path dir) {
        final var avro = dir.resolve("big.avro");
        final var json = dir.resolve("big.jsonl");
        if (Files.exists(avro) && Files.exists(json)) {
            return Result.ok(null);
        }
        final var read = new ParquetReader(ParquetOptions.defaults()).read(STORAGE,
            Location.file(dir.resolve("big.parquet").toString()), WHOLE);
        if (read instanceof Err<Table, ErrorDetails>(final var error)) {
            return new Err<>(error);
        }
        final var table = read.value();
        final var written = new AvroWriter(AvroOptions.defaults()).write(STORAGE, Location.file(avro.toString()),
            table);
        if (!written.ok()) {
            return written;
        }
        LOGGER.info("wrote {}: {} rows", avro, table.size());
        final var lines = new JSONWriter(JSONOptions.ndjson()).write(STORAGE, Location.file(json.toString()), table);
        if (!lines.ok()) {
            return lines;
        }
        LOGGER.info("wrote {}: {} rows", json, table.size());
        return Result.ok(null);
    }

    // The rows of a whole read.
    static Result<Long, ErrorDetails> whole(final Result<Table, ErrorDetails> read) {
        return switch (read) {
            case Ok<Table, ErrorDetails>(final var table) -> Result.ok((long) table.size());
            case Err<Table, ErrorDetails>(final var error) -> new Err<>(error);
        };
    }

    // The rows of a batched read, the stream closed.
    static Result<Long, ErrorDetails> batched(final Stream<Result<Table, ErrorDetails>> batches) {
        try (batches) {
            var rows = 0L;
            for (final var iterator = batches.iterator(); iterator.hasNext(); ) {
                final var batch = iterator.next();
                if (batch instanceof Err<Table, ErrorDetails>(final var error)) {
                    return new Err<>(error);
                }
                rows += batch.value().size();
            }
            return Result.ok(rows);
        }
    }

    static Result<String, ErrorDetails> time(final String name, final Supplier<Result<Long, ErrorDetails>> read,
        final int reps) {
        final var load = ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage();
        final var times = new ArrayList<Double>();
        var rows = 0L;
        for (var i = 0; i < reps; i++) {
            final var start = System.nanoTime();
            final var result = read.get();
            times.add((System.nanoTime() - start) / 1e6);
            if (result instanceof Err<Long, ErrorDetails>(final var error)) {
                return new Err<>(error);
            }
            rows = result.value();
        }
        final var tail = new ArrayList<>(times.size() > 2 ? times.subList(2, times.size()) : times);
        tail.sort(null);
        return Result.ok(String.format("%9.1f ms  rows=%d  load %.2f  | %s", tail.get(tail.size() / 2), rows, load,
            name));
    }

    static Result<Void, ErrorDetails> run(final String[] args) {
        final var out = Bench.option(args, "--out");
        if (args.length < 1 || out == null) {
            return Result.fail(Kind.INVALID, "usage: Decoders <dir> --out <file> [--reps N]");
        }
        final var reps = Bench.option(args, "--reps") == null ? 7 : Integer.parseInt(Bench.option(args, "--reps"));
        final var dir = Path.of(args[0]);
        final var prepared = prepare(dir);
        if (!prepared.ok()) {
            return prepared;
        }
        final var avro = Location.file(dir.resolve("big.avro").toString());
        final var json = Location.file(dir.resolve("big.jsonl").toString());
        final var avros = new AvroReader(AvroOptions.defaults());
        final var jsons = new JSONReader(JSONOptions.defaults());
        final var size = PhysicalTableScan.SIZE;
        final List<Timing> timings = List.of(
            new Timing("avro whole", () -> whole(avros.read(STORAGE, avro, WHOLE))),
            new Timing("avro batches " + size, () -> batched(avros.batches(STORAGE, avro, size, WHOLE))),
            new Timing("json whole", () -> whole(jsons.read(STORAGE, json, WHOLE))),
            new Timing("json batches " + size, () -> batched(jsons.batches(STORAGE, json, size, WHOLE, null))));
        System.gc();
        for (final var timing : timings) {
            final var line = time(timing.name(), timing.read(), reps);
            if (line instanceof Err<String, ErrorDetails>(final var error)) {
                return new Err<>(error);
            }
            final var written = Bench.write(Path.of(out), line.value());
            if (!written.ok()) {
                return written;
            }
            LOGGER.info("{}", line.value());
        }
        return Result.ok(null);
    }

    /** One read timed, by its name in the out file. */
    record Timing(String name, Supplier<Result<Long, ErrorDetails>> read) {
    }

    /**
     * Time the reads of a directory's {@code big} rows as Avro and JSON lines.
     *
     * @param args the directory and the options
     */
    public static void main(final String[] args) {
        final var result = run(args);
        if (result instanceof Err<Void, ErrorDetails>(final var error)) {
            LOGGER.error("Decoders failed: {}", error);
            System.exit(1);
        }
        System.exit(0);
    }
}
