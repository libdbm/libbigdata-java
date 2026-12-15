package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * An Iceberg backend as a transaction's records name it ({@link Backends#describe}) and read back
 * ({@link Backends#rebuild}): the Dart library's maps, so either library resumes a commit the other prepared.
 */
class DescribeTests {

    private static final LocalCatalog CATALOG = new LocalCatalog(Location.file("/tmp/registry.json"));

    private static final IcebergBackend CUSTOM = new IcebergBackend() {
        @Override
        public Result<Optional<IcebergMetadata>, ErrorDetails> current(final Storage storage, final Location root,
                final boolean oversized) {
            return Result.ok(Optional.empty());
        }

        @Override
        public Result<Long, ErrorDetails> commit(final Storage storage, final Location root, final Build build,
                final boolean oversized) {
            return Result.ok(0L);
        }
    };

    private static Map<String, Object> map(final Object... entries) {
        final var map = new HashMap<String, Object>();
        for (var i = 0; i < entries.length; i += 2) {
            map.put((String) entries[i], entries[i + 1]);
        }
        return map;
    }

    @Test
    void testEachBuiltInBackendIsWrittenAsTheDartLibraryWritesIt() {
        assertEquals(map("name", "filesystem"), Backends.describe(IcebergBackend.filesystem()));
        assertEquals(map("name", "locked", "timeout", 250L),
                Backends.describe(IcebergBackend.locked(Duration.ofMillis(250))));
        assertEquals(map("name", "locked", "timeout", null), Backends.describe(IcebergBackend.locked(null)));
        assertEquals(map("name", "file", "location", "/tmp/t/metadata/v3.metadata.json"),
                Backends.describe(IcebergBackend.file(Location.file("/tmp/t/metadata/v3.metadata.json"))));
        assertEquals(map("name", "catalog", "registry", "/tmp/registry.json"),
                Backends.describe(IcebergBackend.catalog(CATALOG)));
        assertEquals(map("name", "custom"), Backends.describe(CUSTOM));
    }

    @Test
    void testEachBuiltInBackendReadsBack() {
        for (final var backend : List.of(IcebergBackend.filesystem(), IcebergBackend.locked(Duration.ofSeconds(2)),
                IcebergBackend.locked(null), IcebergBackend.catalog(CATALOG),
                IcebergBackend.file(Location.file("/tmp/t/metadata/v3.metadata.json")))) {
            final var described = Backends.describe(backend);
            assertEquals(described, Backends.describe(Backends.rebuild(described).orElseThrow()));
        }
    }

    @Test
    void testACustomBackendReadsBackAsNone() {
        assertEquals(Optional.empty(), Backends.rebuild(map("name", "custom")));
        assertEquals(Optional.empty(), Backends.rebuild(map("name", "locked")));
        assertEquals(Optional.empty(), Backends.rebuild(map("name", "unknown")));
    }
}
