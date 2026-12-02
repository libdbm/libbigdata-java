package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.iceberg.DeleteTests.STORAGE;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.ids;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.range;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.rows;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.snapshots;
import static com.libdbm.bigdata.format.iceberg.DeleteTests.summary;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link IcebergOptions#summary}: the caller's properties in the summary of every snapshot the writer commits, a
 * write, an overwrite and a mutation; a key the writer sets itself is INVALID.
 */
class SummaryTests {

    private static final Map<String, String> WATERMARK = Map.of("app.watermark", "42");

    @TempDir
    private Path path;

    private Location root;

    @BeforeEach
    void setup() {
        root = Location.file(path.toString());
    }

    private static IcebergOptions options() {
        return IcebergOptions.builder().summary(WATERMARK).build();
    }

    @Test
    void testTheSummaryIsInEverySnapshotCommitted() {
        ok(new IcebergWriter(options()).write(STORAGE, root, rows(range(4))));
        assertEquals("42", summary(path).get("app.watermark"));
        assertEquals("append", summary(path).get("operation"));
        assertEquals("4", summary(path).get("total-records"));
        ok(new IcebergWriter(options().toBuilder().mode(IcebergWriteMode.OVERWRITE).build()).write(STORAGE, root,
                rows(range(3))));
        assertEquals("42", summary(path).get("app.watermark"));
        assertEquals("overwrite", summary(path).get("operation"));
        ok(new IcebergMutations(STORAGE, root, options()).delete(ids(id -> id == 0), null));
        assertEquals(3, snapshots(path).size());
        assertEquals("42", summary(path).get("app.watermark"));
        // Without the option, a snapshot holds the writer's keys only.
        ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, rows(range(1))));
        assertEquals(null, summary(path).get("app.watermark"));
    }

    @Test
    void testAKeyTheWriterSetsIsInvalid() {
        for (final var key : List.of("operation", "added-data-files", "deleted-records", "removed-delete-files",
                "changed-partition-count", "total-records")) {
            failsWith(IcebergOptions.builder().summary(Map.of(key, "x")).build().check(), Kind.INVALID,
                    "IcebergOptions.summary cannot set \"" + key + "\", which the writer sets");
        }
        // Nothing is committed.
        failsWith(new IcebergWriter(IcebergOptions.builder().summary(Map.of("operation", "x")).build()).write(STORAGE,
                root, rows(range(2))), Kind.INVALID);
        ok(new IcebergWriter(IcebergOptions.defaults()).write(STORAGE, root, rows(range(2))));
        assertEquals(1, snapshots(path).size());
    }

    @Test
    void testTheSummaryIsCopied() {
        final var pairs = new HashMap<String, String>();
        pairs.put("a", "1");
        final var options = IcebergOptions.builder().summary(pairs).build();
        pairs.put("b", "2");
        assertEquals(Map.of("a", "1"), options.summary());
        assertEquals(Map.of(), IcebergOptions.defaults().summary());
    }
}
