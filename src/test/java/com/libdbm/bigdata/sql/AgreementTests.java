package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Calendar;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The agreement suites with the {@code duckdb} command, for joins and for the time functions: the same statement over
 * the same Parquet file (written here) gives the same rows here and in DuckDB. Each statement is one run; each is
 * skipped when the {@code duckdb} command is missing. The random data draws from {@link Random} with fixed seeds.
 */
@Tag("interop")
@Timeout(120)
class AgreementTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    static Path directory;

    /**
     * Skips the test unless the {@code duckdb} command runs.
     */
    private static void duckdb() {
        assumeTrue(probe(), "duckdb not available");
    }

    private static boolean probe() {
        try {
            final var process = new ProcessBuilder("duckdb", "--version").redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD).start();
            return process.waitFor() == 0;
        } catch (final IOException error) {
            return false;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static byte[] drain(final InputStream stream) {
        try (stream) {
            return stream.readAllBytes();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * What {@code duckdb} prints for {@code arguments}, after asserting that it succeeded.
     */
    private static String duckdb(final String... arguments) {
        final var command = new ArrayList<>(List.of("duckdb"));
        command.addAll(List.of(arguments));
        try {
            final var process = new ProcessBuilder(command).start();
            process.getOutputStream().close();
            final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
            final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
            final var code = process.waitFor();
            assertEquals(0, code, () -> new String(errors.join(), StandardCharsets.UTF_8));
            return new String(output.join(), StandardCharsets.UTF_8);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    /**
     * The table {@code sql} gives here, reading files by path.
     */
    private static Table ours(final String sql) {
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().external(true).build()))) {
            return ok(engine.execute(sql));
        }
    }

    private static String write(final String name, final List<Map<String, Object>> rows, final List<Field> fields) {
        final var path = directory.resolve(name).toString();
        ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, Location.file(path), ok(Table.rows("t", rows,
                new Schema(fields)))));
        return path;
    }

    /**
     * Joins with conditions beyond their key equalities, and with none at all.
     */
    @Nested
    class JoinAgreement {

        private static String left;

        private static String right;

        @BeforeAll
        static void setup() {
            final var random = new Random(5);
            left = write("l.parquet", side(300, 0, random), fields());
            right = write("r.parquet", side(250, 1000, random), fields());
        }

        private static List<Field> fields() {
            return List.of(Field.of("id", DataType.INT64, false), Field.of("k", DataType.INT64), Field.of("v",
                    DataType.INT64));
        }

        /**
         * {@code n} rows from {@code start}, a key and a value each NULL one row in eight.
         */
        private static List<Map<String, Object>> side(final int n, final int start, final Random random) {
            final var ids = new ArrayList<Long>();
            final var keys = new ArrayList<Long>();
            final var values = new ArrayList<Long>();
            for (var i = 0; i < n; i++) {
                ids.add((long) start + i);
            }
            for (var i = 0; i < n; i++) {
                keys.add(random.nextInt(8) == 0 ? null : (long) random.nextInt(12));
            }
            for (var i = 0; i < n; i++) {
                values.add(random.nextInt(8) == 0 ? null : (long) random.nextInt(40));
            }
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < n; i++) {
                final var row = new HashMap<String, Object>();
                row.put("id", ids.get(i));
                row.put("k", keys.get(i));
                row.put("v", values.get(i));
                rows.add(row);
            }
            return rows;
        }

        /**
         * The join statements, over the files {@code {l}} and {@code {r}}.
         */
        static Stream<String> queries() {
            final var out = new ArrayList<String>();
            for (final var type : List.of("INNER", "LEFT", "RIGHT", "FULL")) {
                out.add("SELECT l.id AS li, r.id AS ri FROM {l} l " + type + " JOIN {r} r ON l.k = r.k AND l.v < r.v");
                out.add("SELECT l.id AS li, r.id AS ri FROM {l} l " + type + " JOIN {r} r "
                        + "ON l.v BETWEEN r.v - 1 AND r.v + 1");
            }
            out.add("SELECT l.id FROM {l} l WHERE EXISTS (SELECT 1 FROM {r} r WHERE r.k = l.k AND r.v > l.v)");
            out.add("SELECT l.id FROM {l} l WHERE NOT EXISTS (SELECT 1 FROM {r} r WHERE r.k = l.k AND r.v > l.v)");
            out.add("SELECT l.id FROM {l} l WHERE l.k IN (SELECT r.k FROM {r} r WHERE r.v > l.v)");
            out.add("SELECT l.id FROM {l} l WHERE EXISTS (SELECT 1 FROM {r} r WHERE r.v > l.v + 30)");
            return out.stream();
        }

        @ParameterizedTest
        @MethodSource("queries")
        void testOneTestPerQueryAgainstTheDuckDBCLI(final String query) {
            duckdb();
            final var table = ours(query.replace("{l}", "'" + left + "'").replace("{r}", "'" + right + "'"));
            final var mine = table.rows().stream().map(row -> table.schema().fields().stream().map(field -> {
                final var value = row.get(field.name());
                return value == null ? "NULL" : value.toString();
            }).collect(Collectors.joining(","))).sorted().toList();
            final var theirs = duckdb("-noheader", "-csv", "-c", query.replace("{l}", "read_parquet('" + left
                    + "')").replace("{r}", "read_parquet('" + right + "')")).lines().map(String::strip)
                    .filter(line -> !line.isEmpty()).sorted().toList();
            assertEquals(theirs, mine);
        }
    }

    /**
     * The time functions give DuckDB's values over random timestamps, dates and times, before and after 1970. Left
     * out, the differences chosen on purpose: a part finer or coarser than the
     * type ({@code hour} of a {@code DATE}) is invalid here, and {@code DATE_TRUNC} of a {@code DATE} stays a
     * {@code DATE}. Timestamps are compared as microseconds since 1970, epoch seconds and {@code TO_TIMESTAMP} to
     * within a microsecond.
     */
    @Nested
    class TimeAgreement {

        private static String path;

        @BeforeAll
        static void setup() {
            final var random = new Random(11);
            final var rows = 400;
            final var low = Conversions.micros(Instant.parse("1900-01-01T00:00:00Z"));
            final var high = Conversions.micros(Instant.parse("2100-01-01T00:00:00Z"));
            final var records = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < rows; i++) {
                records.add(new HashMap<>(Map.of("id", (long) i)));
            }
            for (final var row : records) {
                row.put("ts", random.nextInt(10) == 0 ? null : instant(low, high, random));
            }
            for (final var row : records) {
                row.put("d", random.nextInt(10) == 0 ? null : LocalDate.ofInstant(instant(low, high, random),
                        ZoneOffset.UTC).atStartOfDay(ZoneOffset.UTC).toInstant());
            }
            for (final var row : records) {
                row.put("t", random.nextInt(10) == 0 ? null : Duration.ofNanos((long) Math.floor(random.nextDouble()
                        * 86400000000L) * 1000));
            }
            path = write("w.parquet", records, List.of(Field.of("id", DataType.INT64, false), Field.of("ts",
                    DataType.TIMESTAMP), Field.of("d", DataType.DATE), Field.of("t", DataType.TIME)));
        }

        private static Instant instant(final long low, final long high, final Random random) {
            final var micros = low + (long) Math.floor(random.nextDouble() * (high - low));
            return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1000);
        }

        /**
         * {@code expression} in DuckDB, whose dates and timestamps are compared as microseconds since 1970.
         */
        private static String micros(final String expression) {
            return "epoch_us(CAST(" + expression + " AS TIMESTAMP))";
        }

        /**
         * The time expressions to compare.
         */
        static Stream<Case> cases() {
            final var out = new ArrayList<Case>();
            final var timestamps = List.of("year", "isoyear", "quarter", "month", "week", "day", "dayofweek", "dow",
                    "isodow", "dayofyear", "doy", "hour", "minute", "second", "millisecond", "microsecond", "epoch");
            final var dates = List.of("year", "isoyear", "quarter", "month", "week", "day", "dayofweek", "isodow",
                    "dayofyear", "epoch");
            final var times = List.of("hour", "minute", "second", "millisecond", "microsecond", "epoch");
            final var truncations = List.of("year", "quarter", "month", "week", "day", "hour", "minute", "second",
                    "millisecond", "microsecond");
            for (final var entry : List.of(Map.entry("ts", timestamps), Map.entry("d", dates), Map.entry("t",
                    times))) {
                final var column = entry.getKey();
                for (final var part : entry.getValue()) {
                    out.add(new Case("EXTRACT(" + part + " FROM " + column + ")", "EXTRACT(" + part + " FROM "
                            + column + ")"));
                    out.add(new Case("DATE_PART('" + part + "', " + column + ")", "date_part('" + part + "', "
                            + column + ")"));
                }
            }
            for (final var name : List.of("YEAR", "QUARTER", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND", "DAYOFWEEK",
                    "DAYOFYEAR", "WEEK")) {
                out.add(new Case(name + "(ts)", name + "(ts)"));
            }
            for (final var part : truncations) {
                out.add(new Case("DATE_TRUNC('" + part + "', ts)", micros("date_trunc('" + part + "', ts)")));
            }
            for (final var part : truncations.subList(0, 5)) {
                out.add(new Case("DATE_TRUNC('" + part + "', d)", micros("date_trunc('" + part + "', d)")));
            }
            for (final var interval : List.of("INTERVAL '1 month'", "INTERVAL '-13 months'",
                    "INTERVAL '1 year 2 months 3 days'", "INTERVAL '3 days 04:05:06.789'", "INTERVAL '90 minutes'",
                    "INTERVAL 7 DAY", "INTERVAL '2 weeks -1 day'")) {
                out.add(new Case("ts + " + interval, micros("ts + " + interval)));
                out.add(new Case("ts - " + interval, micros("ts - " + interval)));
                out.add(new Case("d + " + interval, micros("d + " + interval)));
                out.add(new Case("d - " + interval, micros("d - " + interval)));
                out.add(new Case("DATE_ADD(ts, " + interval + ")", micros("date_add(ts, " + interval + ")")));
                out.add(new Case("DATE_SUB(d, " + interval + ")", micros("d - " + interval)));
            }
            for (final var interval : List.of("INTERVAL '90 minutes'", "INTERVAL '-00:15'",
                    "INTERVAL '13 hours 5 seconds'", "INTERVAL '250 milliseconds'")) {
                out.add(new Case("t + " + interval, "t + " + interval));
                out.add(new Case("t - " + interval, "t - " + interval));
            }
            out.add(new Case("d + 400", micros("d + 400")));
            out.add(new Case("400 + d", micros("400 + d")));
            out.add(new Case("d - 40000", micros("d - 40000")));
            out.add(new Case("d - DATE '2000-02-29'", "d - DATE '2000-02-29'"));
            out.add(new Case("d + t", micros("d + t")));
            final var differences = List.of("year", "quarter", "month", "week", "day", "hour", "minute", "second",
                    "millisecond", "microsecond");
            for (final var part : differences) {
                out.add(new Case("DATE_DIFF('" + part + "', ts, TIMESTAMP '2000-02-29 12:34:56.789')", "date_diff('"
                        + part + "', ts, TIMESTAMP '2000-02-29 12:34:56.789')"));
                out.add(new Case("DATE_DIFF('" + part + "', DATE '1999-12-31', d)", "date_diff('" + part
                        + "', DATE '1999-12-31', d)"));
            }
            for (final var part : differences.subList(5, differences.size())) {
                out.add(new Case("DATE_DIFF('" + part + "', TIME '12:00', t)", "date_diff('" + part
                        + "', TIME '12:00', t)"));
            }
            out.add(new Case("LAST_DAY(ts)", micros("last_day(ts)")));
            // The codes both write alike: DuckDB has no %e, and writes %z and %Z differently.
            for (final var pattern : List.of("%Y-%m-%d %H:%M:%S.%f", "%y%j %I%p %M:%S", "%a %A %d %b %B %Y %H",
                    "%u %w %V %G %%")) {
                out.add(new Case("STRFTIME(ts, '" + pattern + "')", "strftime(ts, '" + pattern + "')"));
                out.add(new Case("STRFTIME(d, '" + pattern + "')", "strftime(d, '" + pattern + "')"));
                out.add(new Case("STRPTIME(STRFTIME(ts, '" + pattern + "'), '" + pattern + "')",
                        micros("strptime(strftime(ts, '" + pattern + "'), '" + pattern + "')")));
            }
            // Not %j: DuckDB carries day 366 of a common year into the next.
            for (final var pattern : List.of("%m", "%d", "%H", "%y", "%Y-%m", "%Y-%j")) {
                out.add(new Case("TRY_STRPTIME(CAST(id AS VARCHAR), '" + pattern + "')",
                        micros("try_strptime(CAST(id AS VARCHAR), '" + pattern + "')")));
            }
            out.add(new Case("EPOCH(ts)", "epoch(ts)"));
            out.add(new Case("EPOCH(d)", "epoch(d)"));
            out.add(new Case("EPOCH_MS(ts)", "epoch_ms(ts)"));
            out.add(new Case("EPOCH_MS(d)", "epoch_ms(d)"));
            out.add(new Case("TO_TIMESTAMP(EPOCH(ts))", micros("to_timestamp(epoch(ts))")));
            out.add(new Case("MAKE_DATE(YEAR(d), MONTH(d), DAY(d))", micros("make_date(year(d), month(d), day(d))")));
            out.add(new Case("MAKE_TIMESTAMP(YEAR(ts), MONTH(ts), DAY(ts), HOUR(ts), MINUTE(ts), "
                    + "EXTRACT(microsecond FROM ts) / 1000000.0)",
                    micros("make_timestamp(year(ts), month(ts), "
                            + "day(ts), hour(ts), minute(ts), extract(microsecond FROM ts) / 1000000.0)")));
            out.add(new Case("MAKE_TIME(HOUR(t), MINUTE(t), EXTRACT(microsecond FROM t) / 1000000.0)",
                    "make_time(hour(t), minute(t), extract(microsecond FROM t) / 1000000.0)"));
            out.add(new Case("LAST_DAY(d)", micros("last_day(d)")));
            return out.stream();
        }

        /**
         * {@code expression} for each row, in {@code id} order, here: an instant as microseconds since 1970.
         */
        private static List<String> ours(final String expression) {
            final var table = AgreementTests.ours("SELECT " + expression + " AS v FROM '" + path + "' ORDER BY id");
            return table.column("v").value().orElseThrow().values().stream().map(value -> switch (value) {
                case null -> "NULL";
                case Instant at -> Long.toString(Conversions.micros(at));
                // DuckDB writes a time's fraction without trailing zeros.
                case Duration at -> Calendar.clock(at, false).replaceFirst("\\.?0+$", "").replaceFirst("\\.$", "");
                default -> value.toString();
            }).toList();
        }

        /**
         * {@code expression} for each row, in {@code id} order, from DuckDB.
         */
        private static List<String> theirs(final String expression) {
            return duckdb("-noheader", "-csv", "-nullvalue", "NULL", "-c", "SET TimeZone = 'UTC'; SELECT "
                    + expression + " AS v FROM read_parquet('" + path + "') ORDER BY id").strip().lines().toList();
        }

        /**
         * {@code text} as a double, or null when it is not a number.
         */
        private static Double number(final String text) {
            try {
                return Double.parseDouble(text);
            } catch (final NumberFormatException error) {
                return null;
            }
        }

        @ParameterizedTest
        @MethodSource("cases")
        void testGroupLoop(final Case cases) {
            duckdb();
            final var left = ours(cases.mine());
            final var right = theirs(cases.duck());
            // Epoch seconds are a double, whose last digit DuckDB can compute differently, and TO_TIMESTAMP rounds a
            // double to microseconds, which DuckDB truncates: those agree to within a microsecond.
            final var mine = cases.mine();
            final var slack = mine.startsWith("TO_TIMESTAMP") ? 1 : mine.toLowerCase(Locale.ROOT).contains("epoch")
                    ? 1e-6 : 0;
            if (slack == 0) {
                assertEquals(right, left);
                return;
            }
            assertEquals(right.size(), left.size());
            for (var i = 0; i < left.size(); i++) {
                final var row = i;
                final var a = number(left.get(i));
                final var b = number(right.get(i));
                if (a == null || b == null) {
                    assertEquals(right.get(i), left.get(i), () -> "row " + row);
                } else {
                    assertEquals(b, a, slack, () -> "row " + row);
                }
            }
        }

        /**
         * A statement here and the same in DuckDB.
         */
        record Case(String mine, String duck) {

            @Override
            public String toString() {
                return mine;
            }
        }
    }
}
