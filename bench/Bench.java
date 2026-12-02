import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.libdbm.bigdata.core.Err;
import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Ok;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.parquet.ParquetOptions;
import org.libdbm.bigdata.format.parquet.ParquetReader;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.sql.EngineOptions;
import org.libdbm.bigdata.sql.SQLEngine;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The SQL benchmark: every Parquet file of a directory written by bench/Data.java is read into memory and registered,
 * then each query of a file runs {@code --reps} times (default 7) and the median of all but the first two is appended
 * to the {@code --out} file with the query's answer (its one row, {@code rows=N}, or {@code ERR <kind>: <message>}):
 * {@code <ms> ms  <answer>  | <query>}.
 *
 * <pre>
 * java -cp target/classes:&lt;Maven class path&gt; bench/Bench.java &lt;dir&gt; &lt;queries.sql&gt; --out &lt;file&gt;
 *     [--reps N] [--spill BYTES]
 * </pre>
 */
public final class Bench {
    private static final Logger LOGGER = LoggerFactory.getLogger(Bench.class);

    /** Each execution's deadline. */
    private static final Duration TIMEOUT = Duration.ofMinutes(1);

    private Bench() {
    }

    static String option(final String[] args, final String name) {
        final var index = Arrays.asList(args).indexOf(name);
        return index < 0 || index + 1 >= args.length ? null : args[index + 1];
    }

    static Result<Void, ErrorDetails> load(final SQLEngine engine, final Path dir) {
        final var reader = new ParquetReader(ParquetOptions.defaults());
        final var caps = ScanOptions.builder().maxRows(null).maxBytes(null).build();
        final List<Path> files;
        try (final var listing = Files.list(dir)) {
            files = listing.filter(file -> file.toString().endsWith(".parquet")).sorted().toList();
        } catch (final IOException error) {
            return new Err<>(ErrorDetails.of(error, Kind.IO));
        }
        for (final var file : files) {
            final var name = file.getFileName().toString().replace(".parquet", "");
            final var table = reader.read(new LocalStorage(), Location.file(file.toString()), caps);
            if (table instanceof Err<Table, ErrorDetails>(final var error)) {
                return new Err<>(error);
            }
            final var registered = engine.register(name, table.value());
            if (!registered.ok()) {
                return registered;
            }
            LOGGER.info("registered {}: {} rows", name, table.value().size());
        }
        return Result.ok(null);
    }

    static Result<List<String>, ErrorDetails> queries(final Path file) {
        final List<String> lines;
        try {
            lines = Files.readAllLines(file);
        } catch (final IOException error) {
            return new Err<>(ErrorDetails.of(error, Kind.IO));
        }
        final var kept = lines.stream().filter(line -> !line.stripLeading().startsWith("--")).toList();
        final var text = String.join("\n", kept);
        final var split = Arrays.stream(text.split(";\\s*(\n|$)")).map(String::strip);
        return Result.ok(split.filter(query -> !query.isBlank()).toList());
    }

    static String answer(final Result<Table, ErrorDetails> result) {
        return switch (result) {
            case Ok<Table, ErrorDetails>(final var table) -> table.size() == 1
                ? "[" + String.join(",", table.rows().getFirst().values().stream().map(String::valueOf).toList()) + "]"
                : "rows=" + table.size();
            case Err<Table, ErrorDetails>(final var error) ->
                "ERR " + error.kind() + ": " + error.message().split("\n")[0];
        };
    }

    static String time(final SQLEngine engine, final String query, final int reps) {
        final var caps = ScanOptions.builder().maxRows(null).maxBytes(null).build();
        final var times = new ArrayList<Double>();
        var answer = "";
        for (var i = 0; i < reps; i++) {
            final var start = System.nanoTime();
            final var result = engine.execute(query, caps, TIMEOUT);
            times.add((System.nanoTime() - start) / 1e6);
            answer = answer(result);
        }
        final var tail = new ArrayList<>(times.size() > 2 ? times.subList(2, times.size()) : times);
        tail.sort(null);
        return String.format("%9.1f ms  %s  | %s", tail.get(tail.size() / 2), answer, query.replaceAll("\\s+", " "));
    }

    static Result<Void, ErrorDetails> write(final Path out, final String line) {
        try {
            Files.writeString(out, line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            return Result.ok(null);
        } catch (final IOException error) {
            return new Err<>(ErrorDetails.of(error, Kind.IO));
        }
    }

    static Result<Void, ErrorDetails> run(final String[] args) {
        final var out = option(args, "--out");
        if (args.length < 2 || out == null) {
            return Result.fail(Kind.INVALID,
                "usage: Bench <dir> <queries.sql> --out <file> [--reps N] [--spill BYTES]");
        }
        final var reps = option(args, "--reps") == null ? 7 : Integer.parseInt(option(args, "--reps"));
        final var spill = option(args, "--spill");
        final var options = spill == null
            ? EngineOptions.unbounded()
            : EngineOptions.builder().threshold(Long.parseLong(spill)).build();
        final var opened = SQLEngine.open(options);
        if (opened instanceof Err<SQLEngine, ErrorDetails>(final var error)) {
            return new Err<>(error);
        }
        final var engine = opened.value();
        try {
            final var loaded = load(engine, Path.of(args[0]));
            if (!loaded.ok()) {
                return loaded;
            }
            final var list = queries(Path.of(args[1]));
            if (list instanceof Err<List<String>, ErrorDetails>(final var error)) {
                return new Err<>(error);
            }
            System.gc();
            for (final var query : list.value()) {
                final var line = time(engine, query, reps);
                final var written = write(Path.of(out), line);
                if (!written.ok()) {
                    return written;
                }
                LOGGER.info("{}", line);
            }
            return Result.ok(null);
        } finally {
            engine.close();
        }
    }

    /**
     * Run the queries of a file over a directory's Parquet inputs.
     *
     * @param args the directory, the query file and the options
     */
    public static void main(final String[] args) {
        final var result = run(args);
        if (result instanceof Err<Void, ErrorDetails>(final var error)) {
            LOGGER.error("Bench failed: {}", error);
            System.exit(1);
        }
        System.exit(0);
    }
}
