import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.LongBinaryOperator;
import org.libdbm.bigdata.core.Column;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Field;
import org.libdbm.bigdata.core.FloatColumn;
import org.libdbm.bigdata.core.IntegerColumn;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.core.StringColumn;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.parquet.ParquetOptions;
import org.libdbm.bigdata.format.parquet.ParquetWriter;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The benchmark's input tables, written as Parquet into a directory for bench/Bench.java and the other benchmarks.
 *
 * <pre>
 *   java -cp target/classes:$(cat target/bench/classpath) bench/Data.java &lt;rows&gt; &lt;dir&gt;
 * </pre>
 *
 * <ul>
 *   <li>big(id, g, v, s, h, t): {@code rows} rows; g = i*7919 % 1000 (1,000 groups), v = (i*31 % 100003) / 100,
 *       s = 'n' || i % 5000, h = i*13 % 100000, t = 'k' || i*17 % 200000.</li>
 *   <li>dim(g, w): 1,000 rows, g = w = i.</li>
 *   <li>mid(h, x): 100,000 rows, h = i, x = i % 7.</li>
 *   <li>dup(h, y): 100,000 rows, h = i % 50000 (two rows a key), y = i.</li>
 *   <li>small(id, h): 25,000 rows, h = i*13 % 10000, for the spilled set operations.</li>
 * </ul>
 */
public final class Data {

    private static final Logger LOGGER = LoggerFactory.getLogger(Data.class);

    private Data() {
    }

    /** {@code result}'s value; a failure ends the program. */
    private static <T> T ok(final Result<T, ErrorDetails> result) {
        if (!result.ok()) {
            throw new IllegalStateException(result.error().toString());
        }
        return result.value();
    }

    private static Table big(final int rows) {
        final var id = new ArrayList<Long>(rows);
        final var g = new ArrayList<Long>(rows);
        final var v = new ArrayList<Double>(rows);
        final var s = new ArrayList<String>(rows);
        final var h = new ArrayList<Long>(rows);
        final var t = new ArrayList<String>(rows);
        for (var i = 0L; i < rows; i++) {
            id.add(i);
            g.add(i * 7919 % 1000);
            v.add((i * 31 % 100003) / 100.0);
            s.add("n" + i % 5000);
            h.add(i * 13 % 100000);
            t.add("k" + i * 17 % 200000);
        }
        final List<Column> columns = List.of(ok(IntegerColumn.of("id", DataType.INT64, id, false)),
                ok(IntegerColumn.of("g", DataType.INT64, g, false)), ok(FloatColumn.of("v", DataType.FLOAT64, v,
                false)), ok(StringColumn.of("s", s, false)), ok(IntegerColumn.of("h", DataType.INT64, h, false)),
                ok(StringColumn.of("t", t, false)));
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("g", DataType.INT64,
                false), Field.of("v", DataType.FLOAT64, false), Field.of("s", DataType.STRING, false),
                Field.of("h", DataType.INT64, false), Field.of("t", DataType.STRING, false)));
        return ok(Table.of("big", columns, schema));
    }

    /** A table of int64 columns {@code names}, column c's row i being {@code value(c, i)}. */
    private static Table ints(final String name, final List<String> names, final int rows,
            final LongBinaryOperator value) {
        final var columns = new ArrayList<Column>();
        final var fields = new ArrayList<Field>();
        for (var c = 0; c < names.size(); c++) {
            final var values = new ArrayList<Long>(rows);
            for (var i = 0; i < rows; i++) {
                values.add(value.applyAsLong(c, i));
            }
            columns.add(ok(IntegerColumn.of(names.get(c), DataType.INT64, values, false)));
            fields.add(Field.of(names.get(c), DataType.INT64, false));
        }
        return ok(Table.of(name, columns, new Schema(fields)));
    }

    public static void main(final String[] args) throws Exception {
        if (args.length != 2) {
            LOGGER.error("usage: Data <rows> <dir>");
            System.exit(64);
        }
        final var rows = Integer.parseInt(args[0]);
        final var dir = Files.createDirectories(Path.of(args[1]));
        final var tables = new LinkedHashMap<String, Table>();
        tables.put("big", big(rows));
        tables.put("dim", ints("dim", List.of("g", "w"), 1000, (c, i) -> i));
        tables.put("mid", ints("mid", List.of("h", "x"), 100_000, (c, i) -> c == 0 ? i : i % 7));
        tables.put("dup", ints("dup", List.of("h", "y"), 100_000, (c, i) -> c == 0 ? i % 50_000 : i));
        tables.put("small", ints("small", List.of("id", "h"), 25_000, (c, i) -> c == 0 ? i : i * 13 % 10_000));
        final var writer = new ParquetWriter(ParquetOptions.defaults());
        for (final var entry : tables.entrySet()) {
            ok(writer.write(new LocalStorage(), Location.file(dir.resolve(entry.getKey() + ".parquet").toString()),
                    entry.getValue()));
            LOGGER.info("{}: {} rows", entry.getKey(), entry.getValue().size());
        }
    }
}
