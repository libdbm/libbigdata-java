package com.libdbm.bigdata.format;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.json.JSONReader;
import com.libdbm.bigdata.format.json.JSONWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Who owns what a reader or writer is given: {@code JSONReader} leaves the caller's stream
 * open, as its javadoc says, and a CSV or JSON write that throws part way leaves no file behind, as the Arrow
 * and Avro writes do.
 */
class OwnershipTests {

    @TempDir
    private Path directory;

    /**
     * One table, then a batch whose stream throws, as a caller's mapping can.
     */
    private static Stream<Result<Table, ErrorDetails>> throwing() {
        final var first = Table.rows("t", List.of(Map.of("a", 1L)));
        return Stream.of(0, 1).map(index -> {
            if (index == 1) {
                throw new IllegalStateException("the caller failed");
            }
            return first;
        });
    }

    @Test
    void testAJSONReadFromAStreamLeavesTheCallersStreamOpen() {
        final var stream = new Recording("[{\"a\":1}]");
        assertEquals(List.of(Map.of("a", 1L)), ok(new JSONReader(JSONOptions.defaults()).read(stream,
                ScanOptions.defaults())).rows());
        assertFalse(stream.closed, "the reader closed the caller's stream");
    }

    private List<Path> files() throws IOException {
        try (var entries = Files.list(directory)) {
            return entries.toList();
        }
    }

    @Test
    void testACSVWriteThatThrowsLeavesNoFile() throws IOException {
        final var location = Location.file(directory.resolve("t.csv").toString());
        assertThrows(IllegalStateException.class, () -> new CSVWriter(CSVOptions.defaults()).write(new LocalStorage(),
                location, throwing()));
        assertEquals(List.of(), files());
    }

    @Test
    void testAJSONWriteThatThrowsLeavesNoFile() throws IOException {
        final var location = Location.file(directory.resolve("t.json").toString());
        assertThrows(IllegalStateException.class, () -> new JSONWriter(JSONOptions.defaults()).write(
                new LocalStorage(), location, throwing()));
        assertEquals(List.of(), files());
    }

    /**
     * A stream that records whether it was closed.
     */
    private static final class Recording extends ByteArrayInputStream {

        private boolean closed;

        Recording(final String text) {
            super(text.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }
    }
}
