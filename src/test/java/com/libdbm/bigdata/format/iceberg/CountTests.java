package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link IcebergScan#count} and {@link IcebergReader#count}: a snapshot's live rows from its manifests, the data files'
 * record counts, compared with the rows a read gives; empty when a position or an equality delete file applies, or the
 * scan has a filter; at a pinned snapshot; and no table failing as a read does.
 */
@Timeout(60)
class CountTests {

    private static final LocalStorage LOCAL = new LocalStorage();
    private static final IcebergWriter WRITER = new IcebergWriter(IcebergOptions.defaults());
    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64, false)));

    @TempDir
    Path directory;

    private SQLEngine engine;

    /**
     * The ids {@code from} to {@code to}, exclusive.
     */
    private static Table ids(final long from, final long to) {
        return ok(Table.rows("t", LongStream.range(from, to).<Map<String, Object>>mapToObj(id -> Map.of("id", id))
                .toList(), SCHEMA));
    }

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
        return Location.file(path().toString());
    }

    /**
     * Two appends, 40 and 20 rows.
     */
    private void write() {
        ok(WRITER.write(LOCAL, root(), ids(0, 40)));
        ok(WRITER.write(LOCAL, root(), ids(40, 60)));
    }

    private OptionalLong count(final IcebergOptions options) {
        return ok(IcebergScan.builder(LOCAL, root()).options(options).build().count());
    }

    private OptionalLong count() {
        return count(IcebergOptions.defaults());
    }

    /**
     * The rows a read of the whole table gives.
     */
    private long read() {
        return ok(new IcebergReader(IcebergOptions.defaults()).read(LOCAL, root(), new ScanOptions(null, null, null,
                null, null))).size();
    }

    @Test
    void testACountIsTheSumOfTheDataFilesRecords() {
        write();
        assertEquals(OptionalLong.of(60), count());
        assertEquals(60, read());
    }

    @Test
    void testACopyOnWriteDeleteIsCounted() {
        write();
        ok(engine.execute("DELETE FROM '" + path() + "' WHERE id < 5"));
        assertEquals(OptionalLong.of(55), count());
        assertEquals(55, read());
    }

    @Test
    void testAPositionDeleteMakesTheCountUnknown() {
        write();
        Tables.properties(path(), Map.of("write.delete.mode", "merge-on-read"));
        ok(engine.execute("DELETE FROM '" + path() + "' WHERE id < 5"));
        assertEquals(OptionalLong.empty(), count());
        assertEquals(55, read());
    }

    @Test
    void testAnEqualityDeleteMakesTheCountUnknown() {
        write();
        Tables.equality(path(), "id", List.of(1L, 2L));
        assertEquals(OptionalLong.empty(), count());
        assertEquals(58, read());
    }

    @Test
    void testACountAtASnapshotIsThatSnapshotsRows() {
        ok(WRITER.write(LOCAL, root(), ids(0, 40)));
        final var first = (Long) ok(new IcebergReader(IcebergOptions.defaults()).metadata(LOCAL, root())).json()
                .get("current-snapshot-id");
        ok(WRITER.write(LOCAL, root(), ids(40, 60)));
        assertEquals(OptionalLong.of(40), count(IcebergOptions.builder().snapshot(first).build()));
    }

    /**
     * A scan's own filter skips files from its reads, so the manifests cannot say what they hold.
     */
    @Test
    void testAScanWithAFilterCountsNothing() {
        write();
        final var scan = IcebergScan.builder(LOCAL, root()).filter(RowFilter.compare("id", FilterOp.GE, 40L)).build();
        assertEquals(OptionalLong.empty(), ok(scan.count()));
        assertEquals(20, ok(scan.read(new ScanOptions(null, null, null, null, null))).size());
    }

    @Test
    void testNoTableFailsAsAReadDoes() {
        final var error = failsWith(IcebergScan.builder(LOCAL, root()).build().count(), Kind.MISSING);
        assertEquals(error.message(), failsWith(IcebergScan.builder(LOCAL, root()).build().schema(), Kind.MISSING)
                .message());
    }
}
