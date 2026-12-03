package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.OptionalLong;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link ParquetScan#count}: the footer's row count, the read {@code rows()} makes,
 * compared with the rows a read gives, and a file that cannot be read failing as its schema does; a scan with a
 * filter of its own, and a format whose metadata cannot say ({@code Scan.count}'s default), count nothing.
 */
@Timeout(60)
class CountTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    @TempDir
    private Path directory;

    /**
     * 1,000 ids in 10 row groups of 100.
     */
    private Location path;

    @BeforeEach
    void setup() {
        path = Location.file(directory.resolve("d.parquet").toString());
        ok(new ParquetWriter(ParquetOptions.builder().rows(100).build()).write(LOCAL, path, Written.table(
                List.of(Written.longs("id", DataType.INT64, Written.range(1000), false)),
                Field.of("id", DataType.INT64, false))));
    }

    @Test
    void testACountIsTheFootersRows() {
        final var scan = ParquetScan.builder(LOCAL, path).build();
        assertEquals(OptionalLong.of(1000), ok(scan.count()));
        assertEquals(ok(scan.rows()), ok(scan.count()));
        assertEquals(1000, ok(scan.read(new ScanOptions(null, null, null, null, null))).size());
    }

    /**
     * A scan's own filter prunes row groups from its reads, so the footer cannot say what they hold.
     */
    @Test
    void testAScanWithAFilterCountsNothing() {
        final var filter = RowFilter.compare("id", FilterOp.LT, 150L);
        final var scan = ParquetScan.builder(LOCAL, path).filter(filter).build();
        assertEquals(OptionalLong.empty(), ok(scan.count()));
        assertEquals(200, ok(scan.read(new ScanOptions(null, null, null, null, null))).size());
    }

    @Test
    void testAnUnreadableFileFailsAsItsSchemaDoes() throws IOException {
        final var missing = Location.file(directory.resolve("none.parquet").toString());
        failsWith(ParquetScan.builder(LOCAL, missing).build().count(), Kind.MISSING);
        final var bad = directory.resolve("bad.parquet");
        Files.write(bad, new byte[]{'P', 'A', 'R', '1', 0, 0, 0, 0, 'P', 'A', 'R', '1'});
        final var at = Location.file(bad.toString());
        final var error = failsWith(ParquetScan.builder(LOCAL, at).build().count(), Kind.CORRUPT);
        assertEquals(error.message(), failsWith(ParquetScan.builder(LOCAL, at).build().schema(), Kind.CORRUPT)
                .message());
    }

    @Test
    void testAFormatWhoseMetadataCannotSayCountsNothing() throws IOException {
        final var csv = directory.resolve("d.csv");
        Files.writeString(csv, "id\n1\n2\n");
        final var scan = ok(Formats.installed().open(LOCAL, Location.file(csv.toString()), Context.empty()));
        assertEquals(OptionalLong.empty(), ok(scan.count()));
    }
}
