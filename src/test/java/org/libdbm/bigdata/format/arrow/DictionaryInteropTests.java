package org.libdbm.bigdata.format.arrow;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * Arrow files pyarrow writes, with dictionary-encoded columns read as their values, delta dictionary batches included
 * in a stream and a file, and an index outside its dictionary CORRUPT; and a date64 carrying a time of day read as
 * its day. Each test runs {@code python3 -I} with pyarrow, is skipped when it is missing, and has a timeout, since it
 * waits for a process.
 */
@Timeout(120)
class DictionaryInteropTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    @TempDir
    private Path directory;

    // Runs script, skipping the test when python3 with pyarrow is missing, and asserts that it succeeded.
    private static void python(final String script) {
        try {
            final var probe = new ProcessBuilder("python3", "-I", "-c", "import pyarrow").redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD).start();
            assumeTrue(probe.waitFor() == 0, "python3 with pyarrow not available");
            final var process = new ProcessBuilder("python3", "-I", "-c", script).redirectErrorStream(true).start();
            process.getOutputStream().close();
            final var output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, process.waitFor(), output);
        } catch (final IOException error) {
            assumeTrue(false, "python3 not available: " + error.getMessage());
        } catch (final InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(error);
        }
    }

    @ParameterizedTest(name = "dictionary columns read as their values ({0})")
    @CsvSource(delimiter = '|', value = {
            "s.arrows|pa.ipc.new_stream(path, schema, options=pa.ipc.IpcWriteOptions(emit_dictionary_deltas=True))",
            "f.arrow|pa.ipc.new_file(path, schema, options=pa.ipc.IpcWriteOptions(emit_dictionary_deltas=True))"})
    void testDictionaryColumnsReadAsTheirValues(final String name, final String writer) {
        final var path = directory.resolve(name).toString();
        python("""
                import pyarrow as pa
                path = "%s"
                schema = pa.schema([("id", pa.int64()), ("s", pa.dictionary(pa.int32(), pa.string()))])
                w = %s
                # The second batch adds "c" to the dictionary: a delta batch.
                w.write_batch(pa.record_batch([pa.array([1, 2, 3]), pa.DictionaryArray.from_arrays([0, 1, None], \
                ["a", "b"])], schema=schema))
                w.write_batch(pa.record_batch([pa.array([4, 5]), pa.DictionaryArray.from_arrays([2, 0], \
                ["a", "b", "c"])], schema=schema))
                w.close()
                """.formatted(path, writer));
        final var table = ok(READER.read(LOCAL, Location.file(path), ScanOptions.defaults()));
        assertEquals(Arrays.asList("a", "b", null, "c", "a"), table.column("s").value().orElseThrow().values());
        assertEquals(DataType.STRING, table.schema().field("s").orElseThrow().type());
    }

    @Test
    void testAnIndexOutsideItsDictionaryIsCorrupt() {
        final var path = directory.resolve("bad.arrows").toString();
        python("""
                import pyarrow as pa
                schema = pa.schema([("s", pa.dictionary(pa.int32(), pa.string()))])
                w = pa.ipc.new_stream("%s", schema)
                w.write_batch(pa.record_batch([pa.DictionaryArray.from_arrays(pa.array([0, 7], pa.int32()), \
                pa.array(["a", "b"]), safe=False)], schema=schema))
                w.close()
                """.formatted(path));
        failsWith(READER.read(LOCAL, Location.file(path), ScanOptions.defaults()), Kind.CORRUPT,
                "dictionary index 7");
    }

    @Test
    void testADate64WithATimeOfDayReadsAsItsDay() {
        final var path = directory.resolve("d.arrow").toString();
        python("""
                import pyarrow as pa
                day = 86400000
                t = pa.table({"d": pa.array([day + 3600000, 2 * day], pa.date64())})
                with pa.ipc.new_file("%s", t.schema) as w:
                    w.write_table(t)
                """.formatted(path));
        final var table = ok(READER.read(LOCAL, Location.file(path), ScanOptions.defaults()));
        assertEquals(List.of(Instant.parse("1970-01-02T00:00:00Z"), Instant.parse("1970-01-03T00:00:00Z")),
                table.column("d").value().orElseThrow().values());
    }
}
