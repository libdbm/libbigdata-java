package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.format.parquet.internal.thrift.CompactReader;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Nested records are assembled in windows from leaf cursors that pull a page window
 * at a time, and a row group's declared {@code total_byte_size} decides nothing for a streaming
 * read. The fixture (pyarrow, two row groups of 1 KiB pages) holds a list of up to 30 values a row, a struct with
 * NULLs and a map, so a window ends inside pages and inside records.
 */
class NestedWindowsTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final Location FILE = Chunks.fixture("nested_pages.parquet");

    @TempDir
    Path directory;

    /**
     * The rows the fixture was written with, but for the lists' lengths.
     */
    private static void check(final List<Map<String, Object>> rows) {
        assertEquals(3000, rows.size());
        for (var i = 0; i < rows.size(); i++) {
            final var row = rows.get(i);
            assertEquals(i, ((Number) row.get("id")).longValue());
            final var list = (List<?>) row.get("l");
            if (i % 11 == 5) {
                assertNull(list);
            } else {
                final var expected = new ArrayList<Long>();
                for (var j = 0; j < list.size(); j++) {
                    expected.add(i % 2 == 1 ? i * 100L + j : (long) j);
                }
                assertEquals(expected, list.stream().map(value -> ((Number) value).longValue()).toList());
            }
            if (i % 13 == 7) {
                assertNull(row.get("s"));
            } else {
                final var struct = new HashMap<String, Object>();
                struct.put("a", (long) i);
                struct.put("b", i % 3 == 0 ? null : "b" + i % 50);
                final var actual = new HashMap<String, Object>((Map<String, ?>) row.get("s"));
                actual.put("a", ((Number) actual.get("a")).longValue());
                assertEquals(struct, actual);
            }
            if (i % 17 == 3) {
                assertNull(row.get("m"));
            } else {
                final var map = new LinkedHashMap<String, Long>();
                for (var j = 0; j < i % 4; j++) {
                    map.put("k" + j, (long) j * i);
                }
                final var actual = new LinkedHashMap<String, Long>();
                ((Map<?, ?>) row.get("m")).forEach((key, value) -> actual.put((String) key,
                        ((Number) value).longValue()));
                assertEquals(map, actual);
            }
        }
    }

    private static List<Map<String, Object>> batches(final Location location, final int size) {
        final var rows = new ArrayList<Map<String, Object>>();
        try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL, location, size,
                ScanOptions.defaults())) {
            batches.forEach(batch -> {
                final var table = ok(batch);
                assertTrue(table.size() <= size, () -> table.size() + " rows in a batch of " + size);
                rows.addAll(table.rows());
            });
        }
        return rows;
    }

    @Test
    void testAWholeReadGivesEveryRecord() {
        check(ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, FILE, ScanOptions.defaults())).rows());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 7, 500, 1999, 2001, 10000})
    void testBatchesOfSizeGiveEveryRecordInOrder(final int size) {
        check(batches(FILE, size));
    }

    @Test
    void testADeclaredTotalByteSizePast1GiBReadsInBatches() throws IOException {
        final var bytes = Files.readAllBytes(Path.of(FILE.path()));
        final var length = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        final var start = bytes.length - 8 - length;
        final var metadata = FileMetaData.read(new CompactReader(Arrays.copyOfRange(bytes, start, start + length)));
        final var groups = new ArrayList<RowGroup>();
        for (final var group : metadata.groups()) {
            groups.add(new RowGroup(group.columns(), 3L << 30, group.rows(), group.sorting(), group.offset(),
                    group.compressed(), group.ordinal()));
        }
        final var writer = new CompactWriter();
        new FileMetaData(metadata.version(), metadata.schema(), metadata.rows(), groups, metadata.metadata(),
                metadata.creator(), metadata.orders()).write(writer);
        final var footer = writer.bytes();
        final var out = ByteBuffer.allocate(start + footer.length + 8).order(ByteOrder.LITTLE_ENDIAN);
        out.put(bytes, 0, start).put(footer).putInt(footer.length).put("PAR1".getBytes(StandardCharsets.US_ASCII));
        final var path = directory.resolve("large.parquet");
        Files.write(path, out.array());
        check(batches(Location.file(path.toString()), 1000));
    }
}
