package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.delta.internal.Coordinators;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A Delta coordinator as a transaction's records name it ({@link Coordinators#describe}) and read back
 * ({@link Coordinators#rebuild}): the Dart library's maps, so either library resumes a commit the other prepared.
 */
class DescribeTests {

    private static final LocalCatalog CATALOG = new LocalCatalog(Location.file("/tmp/registry.json"));

    private static final DeltaCoordinator FILESYSTEM = DeltaCoordinator.filesystem(3);

    private static final DeltaCoordinator CUSTOM = (log, build, label) -> Result.ok(0L);

    /**
     * {@code entries} as a map that may hold null values, as a JSON object does.
     */
    private static Map<String, Object> map(final Object... entries) {
        final var map = new HashMap<String, Object>();
        for (var i = 0; i < entries.length; i += 2) {
            map.put((String) entries[i], entries[i + 1]);
        }
        return map;
    }

    @Test
    void testEachBuiltInCoordinatorIsWrittenAsTheDartLibraryWritesIt() {
        assertEquals(map("name", "filesystem"), Coordinators.describe(FILESYSTEM));
        assertEquals(map("name", "locked", "timeout", 250L, "inner", map("name", "filesystem")),
                Coordinators.describe(DeltaCoordinator.locked(FILESYSTEM, Duration.ofMillis(250))));
        assertEquals(map("name", "locked", "timeout", null, "inner", map("name", "filesystem")),
                Coordinators.describe(DeltaCoordinator.locked(FILESYSTEM, null)));
        assertEquals(map("name", "catalog", "registry", "/tmp/registry.json", "inner",
                map("name", "locked", "timeout", null, "inner", map("name", "filesystem"))),
                Coordinators.describe(DeltaCoordinator.catalog(CATALOG, DeltaCoordinator.locked(FILESYSTEM, null))));
        assertEquals(map("name", "custom"), Coordinators.describe(CUSTOM));
    }

    @Test
    void testEachBuiltInCoordinatorReadsBack() {
        for (final var coordinator : List.of(FILESYSTEM, DeltaCoordinator.locked(FILESYSTEM, Duration.ofSeconds(2)),
                DeltaCoordinator.locked(FILESYSTEM, null), DeltaCoordinator.catalog(CATALOG, FILESYSTEM),
                DeltaCoordinator.catalog(CATALOG, DeltaCoordinator.locked(FILESYSTEM, null)))) {
            final var described = Coordinators.describe(coordinator);
            assertEquals(described, Coordinators.describe(Coordinators.rebuild(described).orElseThrow()));
        }
    }

    @Test
    void testATimeoutReadBackFromJSONIsAnyNumber() {
        final var rebuilt = Coordinators.rebuild(map("name", "locked", "timeout", 250, "inner",
                map("name", "filesystem"))).orElseThrow();
        assertEquals(map("name", "locked", "timeout", 250L, "inner", map("name", "filesystem")),
                Coordinators.describe(rebuilt));
    }

    @Test
    void testACustomCoordinatorOrOneHoldingItReadsBackAsNone() {
        assertEquals(Optional.empty(), Coordinators.rebuild(map("name", "custom")));
        assertEquals(Optional.empty(), Coordinators.rebuild(Coordinators.describe(DeltaCoordinator.locked(CUSTOM,
                null))));
        assertEquals(Optional.empty(), Coordinators.rebuild(Coordinators.describe(DeltaCoordinator.catalog(CATALOG,
                CUSTOM))));
        assertEquals(Optional.empty(), Coordinators.rebuild(map("name", "locked", "inner", map("name",
                "filesystem"))));
        assertEquals(Optional.empty(), Coordinators.rebuild(map("name", "unknown")));
    }
}
