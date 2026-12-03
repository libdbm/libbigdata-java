package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.internal.reader.Reader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The footer read from the file's last 64 KiB in one read, and the reads of each path counted through a
 * {@link MemoryStorage} whose fault counts {@link Fault.Operation#READ}.
 */
class TailTests {

    private static final ScanOptions UNCAPPED = ScanOptions.builder().maxRows(null).maxBytes(null).build();

    private final AtomicInteger reads = new AtomicInteger();

    private final MemoryStorage storage = new MemoryStorage((operation, location) -> {
        if (operation == Fault.Operation.READ) {
            reads.incrementAndGet();
        }
        return Optional.empty();
    });

    @TempDir
    private Path directory;

    /**
     * {@code count} rows of {@code id} from 0.
     */
    private static Table rows(final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            rows.add(Map.of("id", (long) i));
        }
        return ok(Table.rows("t", rows));
    }

    /**
     * {@code count} rows of an id and a text, so a file of 20,000 rows is far past the tail.
     */
    private static Table wide(final int count) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < count; i++) {
            final var row = new LinkedHashMap<String, Object>();
            row.put("id", (long) i);
            row.put("s", "text " + Long.toHexString(i * 0x9E3779B97F4A7C15L));
            rows.add(row);
        }
        return ok(Table.rows("t", rows));
    }

    @BeforeEach
    void setup() {
        reads.set(0);
    }

    private Location write(final String name, final Table table, final ParquetOptions options) {
        final var location = ok(Location.parse("mem://b/" + name));
        ok(new ParquetWriter(options).write(storage, location, table));
        reads.set(0);
        return location;
    }

    /**
     * The reads {@code body} makes.
     */
    private int counted(final Runnable body) {
        reads.set(0);
        body.run();
        return reads.get();
    }

    @Nested
    class Parquet {

        @Test
        void testAFooterLargerThanTheTailReads() throws IOException {
            // 1,500 columns: a footer past 64 KiB.
            final var rows = new ArrayList<Map<String, Object>>();
            for (var i = 0; i < 3; i++) {
                final var row = new LinkedHashMap<String, Object>();
                for (var c = 0; c < 1500; c++) {
                    row.put("column_number_" + c, (long) i * c);
                }
                rows.add(row);
            }
            final var path = directory.resolve("wide.parquet");
            final var location = Location.file(path.toString());
            final var local = new LocalStorage();
            ok(new ParquetWriter(ParquetOptions.defaults()).write(local, location, ok(Table.rows("t", rows))));
            final var bytes = Files.readAllBytes(path);
            final var footer = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            assertTrue(footer > 64 << 10, "footer " + footer);
            final var table = ok(new ParquetReader(ParquetOptions.defaults()).read(local, location,
                    ScanOptions.defaults()));
            assertEquals(1500, table.columns().size());
            assertEquals(List.of(0L, 1499L, 2998L), table.column("column_number_1499").value().orElseThrow().values());
        }

        @Test
        void testASmallFileIsReadInOneRead() {
            final var location = write("small.parquet", rows(100), ParquetOptions.defaults());
            final var table = ok(new ParquetReader(ParquetOptions.defaults()).read(storage, location,
                    ScanOptions.defaults()));
            assertEquals(100, table.size());
            assertEquals(1, reads.get());
        }
    }

    @Nested
    class Reads {

        @Test
        void testASmallFilesSchemaBatchesAndFooterAreOneReadEach() {
            final var location = write("small.parquet", rows(100), ParquetOptions.defaults());
            final var reader = new ParquetReader(ParquetOptions.defaults());
            assertEquals(1, counted(() -> ok(reader.schema(storage, location, ScanOptions.defaults()))));
            assertEquals(1, counted(() -> {
                try (var batches = reader.batches(storage, location, 7, ScanOptions.defaults())) {
                    assertEquals(100, batches.mapToInt(batch -> ok(batch).size()).sum());
                }
            }));
            assertEquals(1, counted(() -> ok(Reader.footer(storage, location))));
        }

        @Test
        void testASmallFileOfSeveralRowGroupsReadOnAPoolIsOneRead() {
            final var location = write("groups.parquet", rows(1000), ParquetOptions.builder().rows(100).build());
            final var reader = new ParquetReader(ParquetOptions.builder().concurrency(4).build());
            assertEquals(1, counted(() -> assertEquals(1000, ok(reader.read(storage, location, UNCAPPED)).size())));
        }

        @Test
        void testALargeFilesFooterIsItsTailAlone() {
            final var location = write("large.parquet", wide(20_000), ParquetOptions.defaults());
            assertTrue(ok(storage.open(location)).length() > 64 << 10);
            assertEquals(1, counted(() -> ok(Reader.footer(storage, location))));
            assertEquals(1, counted(() -> ok(new ParquetReader(ParquetOptions.defaults()).schema(storage, location,
                    ScanOptions.defaults()))));
        }

        @Test
        void testAFooterPastTheTailIsAReadOfItsOwn() {
            final var row = new LinkedHashMap<String, Object>();
            for (var c = 0; c < 1500; c++) {
                row.put("column_number_" + c, (long) c);
            }
            final var location = write("wide.parquet", ok(Table.rows("t", List.of(row))),
                    ParquetOptions.defaults());
            assertEquals(2, counted(() -> ok(Reader.footer(storage, location))));
        }

        @Test
        void testAFileShorterThanAFooterIsCorruptAfterOneRead() {
            final var location = ok(Location.parse("mem://b/short.parquet"));
            ok(storage.publish(location, new byte[]{'P', 'A', 'R'}));
            assertEquals(1, counted(() -> failsWith(Reader.footer(storage, location), Kind.CORRUPT,
                    "Invalid Parquet file: missing or incorrect magic bytes")));
        }
    }
}
