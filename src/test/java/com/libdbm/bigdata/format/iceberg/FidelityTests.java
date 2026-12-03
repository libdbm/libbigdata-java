package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.iceberg.internal.Commits;
import com.libdbm.bigdata.format.iceberg.internal.Statistics;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A commit keeps the metadata keys it does not write itself, string bounds are truncated as the spec writes them, and
 * malformed metadata is reported plainly. Also: the name mapping is merged into, as Iceberg Java's
 * {@code MappingUtil.update} merges it, not rebuilt from the current names.
 */
class FidelityTests {

    private static final LocalStorage STORAGE = new LocalStorage();

    private Path path;
    private Location root;

    private static Table rows(final long id) {
        return ok(Table.rows("t", List.of(Map.of("id", id))));
    }

    private static Map<String, Object> entry(final long id, final List<String> names, final Object... fields) {
        final var out = new LinkedHashMap<String, Object>();
        out.put("field-id", id);
        out.put("names", names);
        if (fields.length > 0) {
            out.put("fields", new ArrayList<>(List.of(fields)));
        }
        return out;
    }

    @BeforeEach
    void setup(@TempDir final Path temporary) {
        path = temporary.resolve("t");
        root = Location.file(path.toString());
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> metadata() {
        try {
            return (Map<String, Object>) ok(JSON.parse(Files.readString(Tables.latest(path)), true));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    @Test
    void testAWriteCarriesTheKeysItDoesNotKnow() throws IOException {
        ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, rows(1)));
        final var snapshot = metadata().get("current-snapshot-id");
        final var statistics = new LinkedHashMap<String, Object>();
        statistics.put("snapshot-id", snapshot);
        statistics.put("statistics-path", "metadata/stats.puffin");
        statistics.put("file-size-in-bytes", 10L);
        statistics.put("file-footer-size-in-bytes", 4L);
        statistics.put("blob-metadata", List.of());
        final var partition = new LinkedHashMap<String, Object>();
        partition.put("snapshot-id", snapshot);
        partition.put("statistics-path", "metadata/partition.parquet");
        partition.put("file-size-in-bytes", 20L);
        final var carried = new LinkedHashMap<String, Object>();
        carried.put("statistics", List.of(statistics));
        carried.put("partition-statistics", List.of(partition));
        carried.put("x-engine-extension", Map.of("a", 1L));
        final var next = new LinkedHashMap<>(metadata());
        next.putAll(carried);
        Files.writeString(Tables.next(path), JSON.write(next));
        for (final var mode : IcebergWriteMode.values()) {
            ok(new IcebergWriter(IcebergOptions.builder().mode(mode).build()).write(STORAGE, root, rows(2)));
            final var after = metadata();
            for (final var entry : carried.entrySet()) {
                assertEquals(JSON.write(entry.getValue()), JSON.write(after.get(entry.getKey())),
                        mode + " " + entry.getKey());
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void testMalformedMetadataIsReportedPlainly() throws IOException {
        ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, rows(1)));
        final var json = metadata();
        final var schema = ((List<Map<String, Object>>) json.get("schemas")).getLast();
        ((List<Map<String, Object>>) schema.get("fields")).getFirst().remove("name");
        Files.writeString(Tables.next(path), JSON.write(json));
        final var error = failsWith(new IcebergReader(IcebergOptions.defaults()).read(STORAGE, root,
                ScanOptions.defaults()), Kind.CORRUPT, "\"name\" is absent in the table schema");
        assertFalse(error.message().contains("subtype"), error.message());
    }

    /**
     * An id keeps every name it had and gains its current one; a name another id now has is taken from the old.
     */
    @Test
    void testTheNameMappingIsMergedIntoNotRebuilt() {
        final var existing = List.<Object>of(entry(1L, List.of("id")), entry(2L, List.of("old")),
                entry(3L, List.of("gone")), entry(4L, List.of("s"), entry(5L, List.of("a"))));
        final var current = List.<Object>of(entry(1L, List.of("id")), entry(2L, List.of("new")),
                entry(4L, List.of("s"), entry(5L, List.of("b"))), entry(6L, List.of("gone")));
        assertEquals(JSON.write(List.of(entry(1L, List.of("id")), entry(2L, List.of("old", "new")),
                entry(4L, List.of("s"), entry(5L, List.of("a", "b"))), entry(6L, List.of("gone")))),
                JSON.write(Commits.merge(existing, current)));
    }

    @Nested
    class StringBounds {

        private static String text(final int count, final String last) {
            return "a".repeat(count) + last;
        }

        @Test
        void testAreTruncatedTo16CodePointsTheUpperOneRaised() {
            // Short values are whole.
            assertEquals(new Statistics.Range("abc", "xyz"), Statistics.truncated("abc", "xyz"));
            // A long lower bound is its prefix; a long upper bound its prefix with the last code point raised, so it
            // is above every value it bounds.
            assertEquals(new Statistics.Range(text(16, ""), text(15, "c")), Statistics.truncated(text(20, ""),
                    text(15, "bzzzz")));
            // The highest code point cannot be raised: the one before it is.
            assertEquals(text(14, "c"), Statistics.truncated(text(16, ""), text(14, "b\uDBFF\uDFFFzz")).upper());
            // Raising never lands in the surrogate range.
            assertEquals(text(15, "\uE000"), Statistics.truncated(text(16, ""), text(15, "\uD7FFz")).upper());
            // No code point can be raised: no upper bound.
            assertNull(Statistics.truncated(text(16, ""), "\uDBFF\uDFFF".repeat(17)).upper());
        }

        @Test
        void testAWrittenFileRecordsThemAndAFilterStillFindsItsRows() {
            final var value = "k".repeat(30) + "-end";
            final var rows = new ArrayList<Map<String, Object>>();
            rows.add(new LinkedHashMap<>(Map.of("id", 1L, "s", value)));
            rows.add(new LinkedHashMap<>(Map.of("id", 2L, "s", "a")));
            final var schema = new Schema(List.of(Field.of("id", DataType.INT64), Field.of("s", DataType.STRING)));
            ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, ok(Table.rows("t", rows, schema))));
            final var file = DeleteTests.written(root).getFirst();
            assertEquals("a", new String(file.lower().get(2), StandardCharsets.UTF_8));
            assertEquals("k".repeat(15) + "l", new String(file.upper().get(2), StandardCharsets.UTF_8));
            final var ids = new ArrayList<Object>();
            try (var batches = new IcebergReader(IcebergOptions.defaults()).batches(STORAGE, root, 1024,
                    ScanOptions.builder().filter(RowFilter.compare("s", FilterOp.EQ, value)).build())) {
                batches.forEach(batch -> ids.addAll(ok(batch).column("id").value().orElseThrow().values()));
            }
            assertTrue(ids.contains(1L), ids.toString());
        }
    }
}
