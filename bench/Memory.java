import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.dataset.DatasetReader;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.s3.Credentials;
import com.libdbm.bigdata.storage.s3.S3Options;
import com.libdbm.bigdata.storage.s3.S3Storage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The library workloads of bench/memory.sh, one a run, so that it can measure each in its own JVM: its peak RSS and
 * the smallest heap it completes in. It uses only the public API, so it compiles against both builds it compares.
 * {@code layout} writes, from
 * {@code <dir>/big.parquet}, the 8 files of {@code <dir>/large8} (big's rows twice, 2,000,000 rows a file in row groups
 * of 100,000) and the 1,000 files of {@code <dir>/files1000} (big's first 20,000 rows each). {@code s3} opens an object
 * of {@code <bytes>} on a loopback server that ignores Range and answers 200 with the whole object; {@code stream}
 * reads {@code large8} as a stream of 10,000-row batches at {@code concurrency} 8 (the system property {@code
 * concurrency} sets another); {@code schema} reads the schema of {@code files1000}; {@code pruned} reads {@code
 * hive10} and {@code hive100} of bench/Datasets.java eagerly, pruned to {@code k = 3}, 7 times each, the median of
 * the last 5 (the eager path's cost of the plan's Decision 5). Each logs one line starting {@code memory: } with its
 * answer and times.
 *
 * <pre>
 * java -cp &lt;classes&gt;:target/classes:&lt;Maven class path&gt; Memory layout &lt;dir&gt;
 * java -cp ... Memory s3 &lt;bytes&gt; | stream &lt;dir&gt; | schema &lt;dir&gt; | pruned &lt;dir&gt;
 * </pre>
 */
public final class Memory {
    private static final Logger LOGGER = LoggerFactory.getLogger(Memory.class);

    private static final LocalStorage STORAGE = new LocalStorage();

    private Memory() {
    }

    static double since(final long start) {
        return (System.nanoTime() - start) / 1e6;
    }

    static Result<Void, ErrorDetails> layout(final Path dir) {
        final var read = new ParquetReader(ParquetOptions.defaults()).read(STORAGE,
            Location.file(dir.resolve("big.parquet").toString()), ScanOptions.builder().maxRows(null).maxBytes(null)
                .build());
        if (read instanceof Err<Table, ErrorDetails>(final var error)) {
            return new Err<>(error);
        }
        final var big = read.value();
        final var large = dir.resolve("large8");
        if (!Files.exists(large)) {
            final var joined = Table.concat(List.of(big, big));
            if (joined instanceof Err<Table, ErrorDetails>(final var error)) {
                return new Err<>(error);
            }
            final var writer = new ParquetWriter(ParquetOptions.builder().rows(100_000).build());
            for (var i = 0; i < 8; i++) {
                final var written = writer.write(STORAGE, Location.file(large.resolve("part-" + i + ".parquet")
                    .toString()), joined.value());
                if (!written.ok()) {
                    return written;
                }
            }
            LOGGER.info("wrote {}: 8 files of {} rows", large, joined.value().size());
        }
        final var many = dir.resolve("files1000");
        if (!Files.exists(many)) {
            final var part = big.slice(0, 20_000);
            final var writer = new ParquetWriter(ParquetOptions.defaults());
            for (var i = 0; i < 1000; i++) {
                final var written = writer.write(STORAGE, Location.file(many.resolve("f%04d.parquet".formatted(i))
                    .toString()), part);
                if (!written.ok()) {
                    return written;
                }
            }
            LOGGER.info("wrote {}: 1,000 files of {} rows", many, part.size());
        }
        return Result.ok(null);
    }

    static Result<String, ErrorDetails> s3(final long size) {
        final HttpServer server;
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (final IOException error) {
            return new Err<>(ErrorDetails.of(error, Kind.IO));
        }
        server.createContext("/", exchange -> {
            exchange.getResponseHeaders().add("ETag", "\"abc\"");
            exchange.sendResponseHeaders(200, size);
            final var chunk = new byte[1 << 16];
            try (var body = exchange.getResponseBody()) {
                for (long sent = 0; sent < size; sent += chunk.length) {
                    body.write(chunk, 0, (int) Math.min(chunk.length, size - sent));
                }
            } catch (final IOException ignored) {
                // The client ended the exchange: the bounded read stops it here.
            }
        });
        server.start();
        try {
            final var storage = new S3Storage(S3Options.builder().region("us-east-1")
                .credentials(new Credentials("AKID", "TOPSECRET"))
                .endpoint(URI.create("http://127.0.0.1:" + server.getAddress().getPort())).path(true).retries(0)
                .timeout(Duration.ofSeconds(60)).build());
            final var start = System.nanoTime();
            final var opened = storage.open(Location.parse("s3://bucket/object").value());
            final var outcome = opened.ok() ? "Ok" : opened.error().kind() + " " + opened.error().message();
            return Result.ok("open of %d bytes: %s; %.0f ms".formatted(size, outcome, since(start)));
        } finally {
            server.stop(0);
        }
    }

    static Result<String, ErrorDetails> stream(final Path dir) {
        final var concurrency = Integer.getInteger("concurrency", 8);
        final var reader = new DatasetReader(DatasetOptions.builder().concurrency(concurrency).build());
        final var start = System.nanoTime();
        var first = -1.0;
        var rows = 0L;
        try (var batches = reader.batches(STORAGE, Location.file(dir.resolve("large8").toString()), 10_000,
            ScanOptions.defaults())) {
            final var iterator = batches.iterator();
            while (iterator.hasNext()) {
                final var batch = iterator.next();
                if (batch instanceof Err<Table, ErrorDetails>(final var error)) {
                    return new Err<>(error);
                }
                if (first < 0) {
                    first = since(start);
                }
                rows += batch.value().size();
            }
        }
        return Result.ok("stream of %d rows: first batch %.0f ms, all %.0f ms".formatted(rows, first, since(start)));
    }

    static Result<String, ErrorDetails> schema(final Path dir) {
        final var start = System.nanoTime();
        return new DatasetReader(DatasetOptions.defaults())
            .schema(STORAGE, Location.file(dir.resolve("files1000").toString()))
            .map(schema -> "schema of 1,000 files: %d fields; %.0f ms".formatted(schema.fields().size(),
                since(start)));
    }

    static Result<String, ErrorDetails> pruned(final Path dir) {
        final var reader = new DatasetReader(DatasetOptions.defaults());
        final var scan = ScanOptions.builder().filter(RowFilter.compare("k", FilterOp.EQ, 3L)).build();
        final var parts = new ArrayList<String>();
        for (final var layout : List.of("hive10", "hive100")) {
            final var location = Location.file(dir.resolve(layout).toString());
            final var times = new ArrayList<Double>();
            var rows = 0;
            for (var i = 0; i < 7; i++) {
                final var start = System.nanoTime();
                final var read = reader.read(STORAGE, location, scan);
                if (read instanceof Err<Table, ErrorDetails>(final var error)) {
                    return new Err<>(error);
                }
                times.add(since(start));
                rows = read.value().size();
            }
            final var tail = new ArrayList<>(times.subList(2, times.size()));
            tail.sort(null);
            parts.add("%s %d rows %.1f ms".formatted(layout, rows, tail.get(tail.size() / 2)));
        }
        return Result.ok("pruned eager read, k = 3: " + String.join(", ", parts));
    }

    static Result<String, ErrorDetails> run(final String[] args) {
        if (args.length != 2) {
            return Result.fail(Kind.INVALID, "usage: Memory layout|stream|schema|pruned <dir> | s3 <bytes>");
        }
        return switch (args[0]) {
            case "layout" -> layout(Path.of(args[1])).map(ignored -> "layout written");
            case "s3" -> s3(Long.parseLong(args[1]));
            case "stream" -> stream(Path.of(args[1]));
            case "schema" -> schema(Path.of(args[1]));
            case "pruned" -> pruned(Path.of(args[1]));
            default -> Result.fail(Kind.INVALID, "unknown workload " + args[0]);
        };
    }

    /**
     * Run one workload and log its line.
     *
     * @param args the workload and its argument
     */
    public static void main(final String[] args) {
        final var result = run(args);
        if (result instanceof Err<String, ErrorDetails>(final var error)) {
            LOGGER.error("Memory failed: {}", error);
            System.exit(1);
        }
        LOGGER.info("memory: {}", result.value());
        System.exit(0);
    }
}
