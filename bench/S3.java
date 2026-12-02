import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.dataset.DatasetReader;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.delta.DeltaReader;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.s3.Credentials;
import com.libdbm.bigdata.storage.s3.S3Options;
import com.libdbm.bigdata.storage.s3.S3Storage;
import com.libdbm.bigdata.storage.s3.internal.HTTPTransport;
import com.libdbm.bigdata.storage.s3.internal.Request;
import com.libdbm.bigdata.storage.s3.internal.Signer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The s3 workloads, against the throwaway store bench/s3.sh starts. The store's address is the first argument and its keys {@code S3_ACCESS} and {@code S3_SECRET}; every object
 * is under {@code s3://<bucket>/bench/}.
 *
 * <ul>
 *   <li>{@code setup}: creates the bucket and writes the inputs: {@code small.parquet} (1,000 rows) and
 *       {@code big.parquet} (500,000 rows, about 2 MB) of the columns {@code id}, {@code x} and {@code s}; the Delta
 *       table {@code delta} of 12 appends of 1,000 rows (a
 *       checkpoint at version 10, then one commit); the Hive layout {@code hive10} copied from {@code <dir>/hive10};
 *       2,100 empty objects under {@code many}.</li>
 *   <li>{@code count}: each workload once, asking the counting proxy at {@code --counts} for the requests it took.</li>
 *   <li>{@code time}: each workload {@code --reps} times (default 7), the median of all but the first two appended to
 *       the {@code --out} file with the answer, in Bench.java's line form; with {@code --warm N}, only the reads, each
 *       first run N times untimed, so the JIT has compiled them.</li>
 * </ul>
 *
 * <pre>
 * java -cp target/classes:&lt;Maven class path&gt; bench/S3.java setup &lt;endpoint&gt; &lt;bucket&gt; &lt;dir&gt;
 * java -cp ... bench/S3.java count &lt;endpoint&gt; &lt;bucket&gt; --counts &lt;url&gt; --out &lt;file&gt;
 * java -cp ... bench/S3.java time &lt;endpoint&gt; &lt;bucket&gt; --out &lt;file&gt; [--reps N] [--warm N]
 * </pre>
 */
public final class S3 {
    private static final Logger LOGGER = LoggerFactory.getLogger(S3.class);

    private static final int MIB = 1 << 20;

    private S3() {
    }

    /** One workload, by its name in the out file; {@code read} for a read, which a warmed pass times. */
    record Work(String name, boolean read, Supplier<Result<?, ErrorDetails>> run) {
    }

    static Table make(final int rows) {
        final var list = new ArrayList<Map<String, Object>>(rows);
        for (var i = 0; i < rows; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", (long) i);
            row.put("x", i * 0.5);
            row.put("s", "v" + (i % 1000));
            list.add(row);
        }
        return Table.rows("t", list).value();
    }

    static Location at(final String bucket, final String key) {
        return Location.parse("s3://" + bucket + "/bench/" + key).value();
    }

    // Creates the bucket by a signed PUT, retried while the store starts.
    static Result<Void, ErrorDetails> bucket(final URI endpoint, final Credentials credentials, final String bucket) {
        final var transport = new HTTPTransport();
        for (var attempt = 0;; attempt++) {
            final var headers = new HashMap<>(new Signer(credentials, "us-east-1").sign("PUT", "/" + bucket,
                Map.of(), Map.of("host", endpoint.getRawAuthority()), Signer.hash(new byte[0], 0, 0), Instant.now()));
            headers.remove("host");
            final var sent = transport.send(new Request("PUT", endpoint.resolve("/" + bucket), headers, new byte[0],
                0, 0, Request.XML), Duration.ofSeconds(10));
            if (sent.ok()) {
                final var text = new String(sent.value().body(), StandardCharsets.UTF_8);
                if (sent.value().status() == 200 || text.contains("BucketAlreadyOwnedByYou")) {
                    return Result.ok(null);
                }
            }
            if (attempt >= 60) {
                return Result.fail(Kind.IO, "the store did not create bucket " + bucket);
            }
            try {
                Thread.sleep(500);
            } catch (final InterruptedException error) {
                Thread.currentThread().interrupt();
                return Result.fail(Kind.IO, "interrupted");
            }
        }
    }

    static Result<Void, ErrorDetails> setup(final Storage storage, final String bucket, final Path dir) {
        final var writer = new ParquetWriter(ParquetOptions.defaults());
        for (final var entry : Map.of("small.parquet", 1000, "big.parquet", 500_000).entrySet()) {
            final var written = writer.write(storage, at(bucket, entry.getKey()), make(entry.getValue()));
            if (!written.ok()) {
                return written;
            }
        }
        final var delta = new DeltaWriter(DeltaOptions.defaults());
        for (var i = 0; i < 12; i++) {
            final var written = delta.write(storage, at(bucket, "delta"), make(1000));
            if (written instanceof Err<Long, ErrorDetails>(final var error)) {
                return new Err<>(error);
            }
        }
        final var hive = dir.resolve("hive10");
        try (var files = Files.walk(hive)) {
            for (final var file : files.filter(Files::isRegularFile).toList()) {
                final var published = storage.publish(at(bucket, "hive10/" + hive.relativize(file)),
                    Files.readAllBytes(file));
                if (!published.ok()) {
                    return published;
                }
            }
        } catch (final IOException error) {
            return new Err<>(ErrorDetails.of(error, Kind.IO));
        }
        try (var pool = Executors.newFixedThreadPool(16)) {
            final var failures = new ArrayList<Result<Void, ErrorDetails>>();
            final var futures = new ArrayList<Future<Result<Void, ErrorDetails>>>();
            for (var i = 0; i < 2100; i++) {
                final var key = "many/" + i;
                futures.add(pool.submit(() -> storage.publish(at(bucket, key), new byte[0])));
            }
            for (final var future : futures) {
                final var published = future.get();
                if (!published.ok()) {
                    failures.add(published);
                }
            }
            if (!failures.isEmpty()) {
                return failures.getFirst();
            }
        } catch (final Exception error) {
            return Result.fail(Kind.IO, "setup: " + error);
        }
        return Result.ok(null);
    }

    static String answer(final Result<?, ErrorDetails> result) {
        return switch (result) {
            case Ok<?, ErrorDetails>(final Table table) -> "rows=" + table.size();
            case Ok<?, ErrorDetails>(final Schema schema) -> "fields=" + String.join(",", schema.names());
            case Ok<?, ErrorDetails>(final var value) -> String.valueOf(value);
            case Err<?, ErrorDetails>(final var error) -> "ERR " + error.kind().name() + ": "
                + error.message().split("\n")[0];
        };
    }

    // The dataset's batches of 10,000 rows read to the end, their rows counted.
    static Result<String, ErrorDetails> stream(final Storage storage, final Location location) {
        var rows = 0L;
        try (var batches = new DatasetReader(DatasetOptions.defaults()).batches(storage, location, 10_000,
                ScanOptions.defaults())) {
            for (final var batch : (Iterable<Result<Table, ErrorDetails>>) batches::iterator) {
                if (batch instanceof Err<Table, ErrorDetails>(final var error)) {
                    return new Err<>(error);
                }
                rows += batch.value().size();
            }
        }
        return Result.ok("rows=" + rows);
    }

    // Twenty publishes of one new key at once: one is Ok and the others CONFLICT.
    static Result<?, ErrorDetails> race(final Storage storage, final Location location) {
        final var start = new CountDownLatch(1);
        final var results = new ArrayList<Future<Result<Void, ErrorDetails>>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (var i = 0; i < 20; i++) {
                final var bytes = new byte[] {(byte) i};
                results.add(pool.submit(() -> {
                    start.await();
                    return storage.publish(location, bytes);
                }));
            }
            start.countDown();
            var ok = 0;
            var conflict = 0;
            for (final var future : results) {
                final var result = future.get();
                if (result.ok()) {
                    ok++;
                } else if (result.error().kind() == Kind.CONFLICT) {
                    conflict++;
                } else {
                    return result;
                }
            }
            return Result.ok("ok=" + ok + " conflict=" + conflict);
        } catch (final Exception error) {
            return Result.fail(Kind.IO, "race: " + error);
        }
    }

    // 100 writes of 1 MiB to one new object.
    static Result<?, ErrorDetails> write(final Storage storage, final Location location) {
        final var chunk = new byte[MIB];
        Arrays.fill(chunk, (byte) 7);
        final var created = storage.create(location);
        if (created instanceof Err<?, ErrorDetails>(final var error)) {
            return new Err<>(error);
        }
        try (var output = created.value()) {
            for (var i = 0; i < 100; i++) {
                final var written = output.write(chunk);
                if (!written.ok()) {
                    return written;
                }
            }
            final var committed = output.commit();
            if (!committed.ok()) {
                return committed;
            }
            return Result.ok("bytes=" + output.position());
        }
    }

    static List<Work> works(final Storage storage, final String bucket, final boolean timed) {
        final var parquet = new ParquetReader(ParquetOptions.defaults());
        final var id = ScanOptions.builder().projection(List.of("id")).build();
        final var works = new ArrayList<Work>();
        for (final var file : List.of("small", "big")) {
            final var location = at(bucket, file + ".parquet");
            final var name = (file.equals("small") ? "small" : "2 MB") + " parquet: ";
            works.add(new Work(name + "schema", true, () -> parquet.schema(storage, location, ScanOptions.defaults())));
            works.add(new Work(name + "read", true, () -> parquet.read(storage, location, ScanOptions.defaults())));
            works.add(new Work(name + "read id", true, () -> parquet.read(storage, location, id)));
        }
        if (!timed) {
            works.add(new Work("delta: read", true, () -> new DeltaReader(DeltaOptions.defaults()).read(storage,
                at(bucket, "delta"), ScanOptions.defaults())));
        }
        works.add(new Work("dataset hive10: read", true, () -> new DatasetReader(DatasetOptions.defaults())
            .read(storage, at(bucket, "hive10"), ScanOptions.defaults())));
        // Java only: the stream opens each file again after its schema pass (hardening 2, Decision 3).
        works.add(new Work("dataset hive10: stream", true, () -> stream(storage, at(bucket, "hive10"))));
        if (!timed) {
            works.add(new Work("list 2,100 keys", true, () -> {
                try (var entries = storage.list(at(bucket, "many"), true)) {
                    return Result.ok("[" + entries.filter(entry -> entry.ok()).count() + "]");
                }
            }));
        }
        final var runs = new int[] {0};
        // A new key each run, in every process: a key of an earlier pass would conflict twenty times.
        final var process = ProcessHandle.current().pid();
        works.add(new Work("20 racing publishes", false, () -> race(storage, at(bucket, "race/java-" + process + "-"
            + runs[0]++))));
        works.add(new Work("100 MiB streamed write", false, () -> {
            final var location = at(bucket, "stream/java");
            final var written = write(storage, location);
            storage.delete(location);
            return written;
        }));
        return works;
    }

    static Result<String, ErrorDetails> counts(final HttpClient client, final URI url) {
        try {
            return Result.ok(client.send(HttpRequest.newBuilder(url).build(), HttpResponse.BodyHandlers.ofString())
                .body());
        } catch (final IOException error) {
            return new Err<>(ErrorDetails.of(error, Kind.IO));
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return Result.fail(Kind.IO, "interrupted");
        }
    }

    static Result<Void, ErrorDetails> count(final Storage storage, final String bucket, final URI url,
            final Path out) {
        try (var client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            for (final var work : works(storage, bucket, false)) {
                final var before = counts(client, url);
                if (!before.ok()) {
                    return new Err<>(before.error());
                }
                final var answer = answer(work.run().get());
                final var after = counts(client, url);
                if (!after.ok()) {
                    return new Err<>(after.error());
                }
                final var line = String.format("count: %s  %s  | %s", after.value(), answer, work.name());
                final var written = Bench.write(out, line);
                if (!written.ok()) {
                    return written;
                }
                LOGGER.info("{}", line);
            }
        }
        return Result.ok(null);
    }

    // With warm above 0, only the reads, each first run that many times untimed.
    static Result<Void, ErrorDetails> time(final Storage storage, final String bucket, final Path out,
            final int reps, final int warm) {
        System.gc();
        for (final var work : works(storage, bucket, true)) {
            if (warm > 0 && !work.read()) {
                continue;
            }
            for (var i = 0; i < warm; i++) {
                work.run().get();
            }
            final var times = new ArrayList<Double>();
            var answer = "";
            for (var i = 0; i < reps; i++) {
                final var start = System.nanoTime();
                final var result = work.run().get();
                times.add((System.nanoTime() - start) / 1e6);
                answer = answer(result);
            }
            final var tail = new ArrayList<>(times.size() > 2 ? times.subList(2, times.size()) : times);
            tail.sort(null);
            final var line = String.format("%9.1f ms  %s  | %s", tail.get(tail.size() / 2), answer, work.name());
            final var written = Bench.write(out, line);
            if (!written.ok()) {
                return written;
            }
            LOGGER.info("{}", line);
        }
        return Result.ok(null);
    }

    static int number(final String[] args, final String name, final int otherwise) {
        final var text = Bench.option(args, name);
        return text == null ? otherwise : Integer.parseInt(text);
    }

    static Result<Void, ErrorDetails> run(final String[] args) {
        if (args.length < 3 || !List.of("setup", "count", "time").contains(args[0])) {
            return Result.fail(Kind.INVALID, "usage: S3 setup <endpoint> <bucket> <dir> | count <endpoint> <bucket> "
                + "--counts <url> --out <file> | time <endpoint> <bucket> --out <file> [--reps N] [--warm N]");
        }
        final var endpoint = URI.create(args[1]);
        final var bucket = args[2];
        final var credentials = new Credentials(System.getenv("S3_ACCESS"), System.getenv("S3_SECRET"));
        final var storage = new S3Storage(S3Options.builder().region("us-east-1").credentials(credentials)
            .endpoint(endpoint).path(true).build());
        final var out = Bench.option(args, "--out");
        return switch (args[0]) {
            case "setup" -> bucket(endpoint, credentials, bucket).then(ignored -> setup(storage, bucket,
                Path.of(args[3])));
            case "count" -> count(storage, bucket, URI.create(Bench.option(args, "--counts")), Path.of(out));
            default -> time(storage, bucket, Path.of(out), number(args, "--reps", 7), number(args, "--warm", 0));
        };
    }

    /**
     * Set up, count or time the s3 workloads.
     *
     * @param args the mode, the store's address, the bucket and the options
     */
    public static void main(final String[] args) {
        final var result = run(args);
        if (result instanceof Err<Void, ErrorDetails>(final var error)) {
            LOGGER.error("S3 failed: {}", error);
            System.exit(1);
        }
        System.exit(0);
    }
}
