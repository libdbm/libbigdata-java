package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * DuckDB's {@code read_arrow} (its community {@code nanoarrow} extension, through the {@code duckdb} command) against
 * this module: DuckDB reads the files and streams written here, uncompressed and under ZSTD, with the values written,
 * and {@code DESCRIBE} gives the types of the mapping, but for the departures
 * {@link #DEPARTURES} lists. Skipped, saying why, when the extension does not load: it is loaded with
 * autoinstall off, so it must already be in DuckDB's extension directory for the version of the {@code duckdb}
 * command.
 */
@Timeout(120)
class DuckDBTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    /**
     * Loads the extension, never installing it.
     */
    private static final String LOAD = "SET autoinstall_known_extensions = false; LOAD nanoarrow;\n";

    /**
     * The types DuckDB 1.5.5 with {@code nanoarrow} 42e4199 reads differently from the mapping here, as rewrites of
     * the mapping's DuckDB names: a {@code null} column is INTEGER. Not listed, since DuckDB refuses the file instead:
     * a DECIMAL above precision 38, written as a 256-bit decimal ("Unsupported Internal Arrow Type for Decimal
     * d:40,3,256"), so {@link #every()} leaves it out.
     */
    private static final List<Map.Entry<Pattern, String>> DEPARTURES = List.of(
            Map.entry(Pattern.compile("\\bNULL\\b"), "INTEGER"));

    private static boolean loads;

    @TempDir
    private Path directory;

    @BeforeAll
    static void setup() {
        loads = probe();
    }

    private static boolean probe() {
        try {
            final var process = new ProcessBuilder("duckdb", "-c", LOAD).redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD).start();
            return process.waitFor() == 0;
        } catch (final IOException error) {
            return false;
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void loaded() {
        assumeTrue(loads, "DuckDB's nanoarrow extension does not load: the duckdb command is missing, or the "
                + "extension is not in its extension directory for its version (this test never downloads it)");
    }

    // nanoarrow 42e4199 rejects LZ4: "Compression type with value 1 not supported by this build of nanoarrow", for
    // pyarrow's files too.
    static Stream<Arguments> formats() {
        return Stream.of(false, true).flatMap(stream -> Stream.of(ArrowCompression.NONE, ArrowCompression.ZSTD)
                .map(compression -> Arguments.of(stream, compression)));
    }

    /**
     * {@link InteropTests#every()} without its 256-bit decimal, which DuckDB does not read.
     */
    private static Table every() {
        final var every = InteropTests.every();
        return ok(every.select(every.schema().names().stream().filter(name -> !name.equals("wide")).toList()));
    }

    /**
     * DuckDB's name for the type of {@code field}.
     */
    private static String duck(final Field field) {
        return switch (field.type()) {
            case BOOLEAN -> "BOOLEAN";
            case INT8 -> "TINYINT";
            case INT16 -> "SMALLINT";
            case INT32 -> "INTEGER";
            case INT64 -> "BIGINT";
            case FLOAT32 -> "FLOAT";
            case FLOAT64 -> "DOUBLE";
            case STRING -> "VARCHAR";
            case BINARY -> "BLOB";
            case DATE -> "DATE";
            // A UTC timestamp is written with the "UTC" zone, a local one without.
            case TIMESTAMP -> Boolean.TRUE.equals(field.metadata().get(ParquetWriter.LOCAL)) ? "TIMESTAMP"
                    : "TIMESTAMP WITH TIME ZONE";
            case TIME -> "TIME";
            case INTERVAL -> "INTERVAL";
            case UUID -> "UUID";
            case DECIMAL -> "DECIMAL(" + field.precision() + "," + field.scale() + ")";
            case NULL -> "NULL";
            case LIST -> duck(field.children().getFirst()) + "[]";
            case MAP -> {
                final var entry = field.children().getFirst().children();
                yield "MAP(" + duck(entry.getFirst()) + ", " + duck(entry.get(1)) + ")";
            }
            case STRUCT -> field.children().stream().map(child -> child.name() + " " + duck(child))
                    .collect(Collectors.joining(", ", "STRUCT(", ")"));
        };
    }

    private static List<String> duckdb(final String sql) {
        try {
            final var process = new ProcessBuilder("duckdb", "-list", "-separator", "\t", "-noheader").start();
            final var output = CompletableFuture.supplyAsync(() -> drain(process.getInputStream()));
            final var errors = CompletableFuture.supplyAsync(() -> drain(process.getErrorStream()));
            try (var stdin = process.getOutputStream()) {
                stdin.write((LOAD + sql + ";\n").getBytes(StandardCharsets.UTF_8));
            }
            final var code = process.waitFor();
            assertEquals(0, code, () -> sql + ": " + errors.join());
            return output.join().lines().toList();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    private static String drain(final InputStream stream) {
        try (stream) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private String written(final Table table, final boolean stream, final ArrowCompression compression) {
        final var location = Location.file(directory.resolve(stream ? "every.arrows" : "every.arrow").toString());
        ok(new ArrowWriter(ArrowOptions.builder().stream(stream).rows(2).compression(compression).build())
                .write(LOCAL, location, table));
        return location.path();
    }

    @ParameterizedTest
    @MethodSource("formats")
    void testDuckDBReadsEveryCoreTypeWrittenHere(final boolean stream, final ArrowCompression compression) {
        loaded();
        final var path = written(every(), stream, compression);
        assertEquals(List.of(
                "NULL\ttrue\t-128\t-32768\t-2147483648\t-9223372036854775808\t1.5\t3.141592653589793\t"
                        + "héllo \"q\"\t\\x00\\x01\\xFF\t2024-02-29\t2024-02-29 12:34:56.789012+00\t01:01:01.000005\t"
                        + "123.45\t[1, NULL]\t{'a': 1, 'z': x}\t{k=1, j=NULL}\t[{'k': 1, 'v': [a, NULL]}]",
                String.join("\t", Collections.nCopies(18, "NULL")),
                "NULL\tfalse\t127\t32767\t2147483647\t9223372036854775807\t-0.25\t-1e+300\t\t\t1969-12-31\t"
                        + "1969-12-31 23:59:59.999999+00\t00:00:00\t-0.01\t[]\t{'a': NULL, 'z': y}\t{}\t"
                        + "[{'k': NULL, 'v': NULL}]"),
                // A UTC timestamp reads as a timestamp with time zone, printed in the session's zone: UTC here.
                duckdb("SET TimeZone = 'UTC'; SELECT * FROM read_arrow('" + path + "')"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDuckDBDescribesAFileWrittenHereAsItMapsHere(final boolean stream) {
        loaded();
        final var path = written(every(), stream, ArrowCompression.NONE);
        final var schema = every().schema();
        final var expected = schema.fields().stream().map(field -> {
            var type = duck(field);
            for (final var departure : DEPARTURES) {
                type = departure.getKey().matcher(type).replaceAll(departure.getValue());
            }
            return field.name() + "\t" + type;
        }).toList();
        final var found = duckdb("SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_arrow('" + path
                + "'))").stream().map(line -> line.replace("\"", "")).toList();
        assertEquals(expected, found);
    }
}
