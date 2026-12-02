import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetReader;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The dataset workloads of bench/dataset.sh. {@code layout} writes
 * the harness's {@code big} rows ({@code <dir>/big.parquet}) as the Hive layouts {@code <dir>/hive10} and
 * {@code <dir>/hive100}: the rows in order, cut into that many files {@code k=<i>/part.parquet} of equal size. {@code
 * time} reads each layout as a lazy dataset frame, made and run each time: executed whole, pruned to the partition
 * {@code k = 3} and executed, and counted; {@code --reps} times (default 7), the median of all but the first two
 * appended to the {@code --out} file with the answer, in Bench.java's line form. The system property {@code
 * concurrency} sets the files read at once (default 1, as {@link DatasetOptions#defaults()}).
 *
 * <pre>
 * java -cp target/classes:&lt;Maven class path&gt; bench/Datasets.java layout &lt;dir&gt;
 * java -cp target/classes:&lt;Maven class path&gt; bench/Datasets.java time &lt;dir&gt; --out &lt;file&gt; [--reps N]
 * </pre>
 */
public final class Datasets {
    private static final Logger LOGGER = LoggerFactory.getLogger(Datasets.class);

    /** The layouts' file counts. */
    static final List<Integer> LAYOUTS = List.of(10, 100);

    private static final LocalStorage STORAGE = new LocalStorage();

    private Datasets() {
    }

    // The layouts beside big.parquet, each written when its directory is absent.
    static Result<Void, ErrorDetails> layout(final Path dir) {
        final var read = new ParquetReader(ParquetOptions.defaults()).read(STORAGE,
            Location.file(dir.resolve("big.parquet").toString()), ScanOptions.builder().maxRows(null).maxBytes(null)
                .build());
        if (read instanceof Err<Table, ErrorDetails>(final var error)) {
            return new Err<>(error);
        }
        final var table = read.value();
        final var writer = new ParquetWriter(ParquetOptions.defaults());
        for (final var files : LAYOUTS) {
            final var root = dir.resolve("hive" + files);
            if (Files.exists(root)) {
                continue;
            }
            final var size = (table.size() + files - 1) / files;
            for (var k = 0; k < files; k++) {
                final var part = table.slice(Math.min(k * size, table.size()), Math.min((k + 1) * size,
                    table.size()));
                final var written = writer.write(STORAGE, Location.file(root.resolve("k=" + k + "/part.parquet")
                    .toString()), part);
                if (!written.ok()) {
                    return written;
                }
            }
            LOGGER.info("wrote {}: {} rows in {} files", root, table.size(), files);
        }
        return Result.ok(null);
    }

    // The answer of a run, as Bench.java writes one: a count's row, or the rows of a table.
    static String answer(final Result<?, ErrorDetails> result) {
        return switch (result) {
            case Ok<?, ErrorDetails>(final Table table) -> "rows=" + table.size();
            case Ok<?, ErrorDetails>(final var count) -> "[" + count + "]";
            case Err<?, ErrorDetails>(final var error) -> "ERR " + error.kind() + ": " + error.message().split("\n")[0];
        };
    }

    static String time(final String name, final Supplier<Result<?, ErrorDetails>> run, final int reps) {
        final var times = new ArrayList<Double>();
        var answer = "";
        for (var i = 0; i < reps; i++) {
            final var start = System.nanoTime();
            final var result = run.get();
            times.add((System.nanoTime() - start) / 1e6);
            answer = answer(result);
        }
        final var tail = new ArrayList<>(times.size() > 2 ? times.subList(2, times.size()) : times);
        tail.sort(null);
        return String.format("%9.1f ms  %s  | %s", tail.get(tail.size() / 2), answer, name);
    }

    static Result<Void, ErrorDetails> time(final Path dir, final String out, final int reps) {
        final var options = DatasetOptions.builder().concurrency(Integer.getInteger("concurrency", 1)).build();
        final var pruned = ScanOptions.builder().filter(RowFilter.compare("k", FilterOp.EQ, 3L)).build();
        System.gc();
        for (final var files : LAYOUTS) {
            final var at = Location.file(dir.resolve("hive" + files).toString());
            final var name = "dataset hive" + files + ": ";
            final List<Timing> timings = List.of(
                new Timing(name + "execute", () -> DataFrame.read(at, options).then(DataFrame::execute)),
                new Timing(name + "k = 3, execute", () -> DataFrame.read(STORAGE, at, options, pruned)
                    .then(DataFrame::execute)),
                new Timing(name + "count", () -> DataFrame.read(at, options).then(DataFrame::count)));
            for (final var timing : timings) {
                final var line = time(timing.name(), timing.run(), reps);
                final var written = Bench.write(Path.of(out), line);
                if (!written.ok()) {
                    return written;
                }
                LOGGER.info("{}", line);
            }
        }
        return Result.ok(null);
    }

    /** One workload timed, by its name in the out file. */
    record Timing(String name, Supplier<Result<?, ErrorDetails>> run) {
    }

    static Result<Void, ErrorDetails> run(final String[] args) {
        if (args.length >= 2 && args[0].equals("layout")) {
            return layout(Path.of(args[1]));
        }
        final var out = Bench.option(args, "--out");
        if (args.length < 2 || !args[0].equals("time") || out == null) {
            return Result.fail(Kind.INVALID, "usage: Datasets layout <dir> | time <dir> --out <file> [--reps N]");
        }
        final var reps = Bench.option(args, "--reps") == null ? 7 : Integer.parseInt(Bench.option(args, "--reps"));
        return time(Path.of(args[1]), out, reps);
    }

    /**
     * Write the dataset layouts of a directory's {@code big} rows, or time the reads of them.
     *
     * @param args {@code layout} and the directory, or {@code time}, the directory and the options
     */
    public static void main(final String[] args) {
        final var result = run(args);
        if (result instanceof Err<Void, ErrorDetails>(final var error)) {
            LOGGER.error("Datasets failed: {}", error);
            System.exit(1);
        }
        System.exit(0);
    }
}
