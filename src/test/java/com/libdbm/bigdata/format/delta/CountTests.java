package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.OptionalLong;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.WriterTests.ids;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeltaScan#count} and {@link DeltaReader#count}: a table's live rows from
 * its log, each file's {@code numRecords} less its deletion vector's cardinality, compared with the rows a read
 * gives; empty when a file's stats leave the count out or a vector's cardinality is not within it, or the scan has
 * a filter; at a version; and a table the reader refuses, or none, failing as a read does.
 */
@Timeout(60)
class CountTests {

    private static final DeltaWriter APPEND = new DeltaWriter(DeltaOptions.builder().mode(DeltaWriteMode.APPEND)
            .build());

    @TempDir
    Path directory;

    private SQLEngine engine;

    @BeforeEach
    void setup() {
        engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()));
    }

    @AfterEach
    void teardown() {
        engine.close();
    }

    private Path path() {
        return directory.resolve("t");
    }

    private Location root() {
        return location(path());
    }

    /**
     * Three appends of 100 rows each, ids 0 to 299.
     */
    private void write() {
        for (var c = 0; c < 3; c++) {
            ok(APPEND.write(LOCAL, root(), ids(LongStream.range(c * 100L, c * 100L + 100).toArray())));
        }
    }

    private OptionalLong count(final DeltaOptions options) {
        return ok(DeltaScan.builder(LOCAL, root()).options(options).build().count());
    }

    private OptionalLong count() {
        return count(DeltaOptions.defaults());
    }

    /**
     * The rows a read of the whole table gives.
     */
    private long read() {
        return ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, root(), new ScanOptions(null, null, null,
                null, null))).size();
    }

    /**
     * The commit {@code version}'s JSON file.
     */
    private Path commit(final long version) {
        return path().resolve("_delta_log").resolve(String.format("%020d", version) + ".json");
    }

    @Test
    void testACountIsTheSumOfTheFilesRecords() {
        write();
        assertEquals(OptionalLong.of(300), count());
        assertEquals(300, read());
    }

    @Test
    void testACountHonorsDeletionVectors() throws IOException {
        write();
        VectorRuleTests.vectors(LOCAL, root());
        ok(engine.execute("DELETE FROM '" + path() + "' WHERE id % 10 = 0"));
        assertTrue(Files.readString(commit(4)).contains("deletionVector"));
        assertEquals(OptionalLong.of(270), count());
        assertEquals(270, read());
    }

    @Test
    void testACountAtAVersionIsThatVersionsRows() {
        write();
        assertEquals(OptionalLong.of(100), count(DeltaOptions.builder().version(0L).build()));
        assertEquals(OptionalLong.of(200), count(DeltaOptions.builder().version(1L).build()));
    }

    @Test
    void testAnEmptyTableCountsNone() {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, root(), ids()));
        assertEquals(OptionalLong.of(read()), count());
    }

    @Test
    void testAFileWhoseStatsLeaveTheCountOutIsUnknown() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, root(), ids(1, 2, 3)));
        final var log = commit(0);
        Files.writeString(log, Files.readString(log).replaceAll(",\"stats\":\"(\\\\\"|[^\"])*\"", ""));
        assertFalse(Files.readString(log).contains("numRecords"));
        assertEquals(OptionalLong.empty(), count());
        assertEquals(3, read());
    }

    @Test
    void testAVectorCountBeyondTheFilesRecordsIsUnknown() throws IOException {
        ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, root(), ids(1, 2, 3)));
        VectorRuleTests.vectors(LOCAL, root());
        ok(engine.execute("DELETE FROM '" + path() + "' WHERE id = 2"));
        final var log = commit(2);
        assertTrue(Files.readString(log).contains("\"cardinality\":1"));
        Files.writeString(log, Files.readString(log).replace("\"cardinality\":1", "\"cardinality\":4"));
        assertEquals(OptionalLong.empty(), count());
    }

    /**
     * A scan's own filter skips files from its reads, so the log cannot say what they hold.
     */
    @Test
    void testAScanWithAFilterCountsNothing() {
        write();
        final var scan = DeltaScan.builder(LOCAL, root()).filter(RowFilter.compare("id", FilterOp.LT, 50L)).build();
        assertEquals(OptionalLong.empty(), ok(scan.count()));
        assertEquals(100, ok(scan.read(new ScanOptions(null, null, null, null, null))).size());
    }

    @Test
    void testATableTheReaderRefusesIsRefused() {
        write();
        VectorRuleTests.property(LOCAL, root(), "delta.columnMapping.mode", "id");
        failsWith(DeltaScan.builder(LOCAL, root()).build().count(), Kind.UNSUPPORTED,
                "Cannot read Delta table " + root() + ": unsupported column mapping mode \"id\"");
    }

    @Test
    void testNoTableFailsAsAReadDoes() {
        final var error = failsWith(DeltaScan.builder(LOCAL, root()).build().count(), Kind.MISSING);
        assertEquals(error.message(), failsWith(DeltaScan.builder(LOCAL, root()).build().schema(), Kind.MISSING)
                .message());
    }
}
