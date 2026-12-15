package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.format.iceberg.internal.Backends;
import com.libdbm.bigdata.storage.LocalCatalog;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The backends ({@link IcebergBackend}), the registry catalog ({@link IcebergCatalog#catalog}) and the fixed catalog:
 * each factory's current read and commit,
 * the registry's O(1) pointer and its fallback to the listing, the default backend per storage, each refusal off
 * local storage, the reader reading through the options' backend, the fixed catalog, and the backend of one named
 * metadata file.
 */
@Timeout(60)
class BackendTests {

    private static final Location MEMORY = Location.parse("mem://test/table").value();

    /**
     * Retries without waiting long, for tests.
     */
    private static final IcebergBackend.Retries QUICK = new IcebergBackend.Retries(16, Duration.ofMillis(1),
            Duration.ofMillis(1), null);

    private static final String REFUSED = "This Iceberg backend needs a local table; mem://test/table is on mem "
            + "storage";

    @TempDir
    Path directory;

    private LocalStorage local;
    private Location root;
    private LocalCatalog registry;

    /**
     * Readable version 2 metadata of no snapshot, its one column named {@code c<version>}.
     */
    private static String metadata(final Location root, final long version) {
        return "{\"format-version\":2,\"table-uuid\":\"00000000-0000-0000-0000-000000000000\",\"location\":\"" + root
                + "\",\"last-sequence-number\":0,\"last-updated-ms\":0,\"last-column-id\":1,\"current-schema-id\":0,"
                + "\"schemas\":[{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"c" + version
                + "\",\"required\":false,\"type\":\"long\"}]}],\"default-spec-id\":0,\"partition-specs\":[{"
                + "\"spec-id\":0,\"fields\":[]}],\"last-partition-id\":999,\"properties\":{},"
                + "\"current-snapshot-id\":-1,\"snapshots\":[]}";
    }

    /**
     * A build step recording the version of the metadata it evolves.
     */
    private static IcebergBackend.Build build(final Location root, final List<Long> previous) {
        return (metadata, version) -> {
            previous.add(metadata.map(IcebergMetadata::version).orElse(-1L));
            return Result.ok(metadata(root, version));
        };
    }

    private static IcebergBackend.Build build(final Location root) {
        return build(root, new ArrayList<>());
    }

    /**
     * Publishes {@code v<version>.metadata.json} directly, as another writer bypassing the registry would.
     */
    private static void publish(final Storage storage, final Location root, final long version) {
        ok(storage.publish(ok(root.child("metadata/v" + version + ".metadata.json")),
                metadata(root, version).getBytes(StandardCharsets.UTF_8)));
    }

    private static long version(final IcebergCatalog catalog, final Storage storage, final Location root) {
        return ok(catalog.current(storage, root, false)).orElseThrow().version();
    }

    @BeforeEach
    void setup() {
        local = new LocalStorage();
        root = Location.file(directory.resolve("t").toString());
        registry = new LocalCatalog(Location.file(directory.resolve("registry.json").toString()));
    }

    // --- the filesystem and locked backends ------------------------------------------------------------------------

    @Nested
    class Filesystem {

        @Test
        void testTheFilesystemBackendCommitsAndReadsBack() {
            final var storage = new MemoryStorage();
            final var backend = IcebergBackend.filesystem(QUICK);
            assertTrue(ok(backend.current(storage, MEMORY, false)).isEmpty());
            final var previous = new ArrayList<Long>();
            assertEquals(0L, ok(backend.commit(storage, MEMORY, build(MEMORY, previous), false)));
            assertEquals(1L, ok(backend.commit(storage, MEMORY, build(MEMORY, previous), false)));
            assertEquals(List.of(-1L, 0L), previous);
            final var current = ok(backend.current(storage, MEMORY, false)).orElseThrow();
            assertEquals(1L, current.version());
            assertEquals("mem://test/table/metadata/v1.metadata.json", current.file());
        }

        @Test
        void testTheLockedBackendCommitsUnderTheLock() {
            final var backend = IcebergBackend.locked(QUICK, null);
            assertEquals(0L, ok(backend.commit(local, root, build(root), false)));
            assertEquals(1L, ok(backend.commit(local, root, build(root), false)));
            assertEquals(1L, version(backend, local, root));
            assertTrue(Files.exists(directory.resolve("t/metadata/_commit.lock")));
        }

        @Test
        void testTheLockedBackendReadsAnyStorageButCommitsOnlyLocally() {
            final var storage = new MemoryStorage();
            publish(storage, MEMORY, 0);
            final var backend = IcebergBackend.locked(QUICK, null);
            assertEquals(0L, version(backend, storage, MEMORY));
            failsWith(backend.commit(storage, MEMORY, build(MEMORY), false), Kind.UNSUPPORTED, REFUSED);
            assertEquals(0L, version(backend, storage, MEMORY));
        }

        @Test
        void testACommitReadsThroughTheBackendsOwnCurrent() {
            // An empty newest metadata file: the commit's read fails as the backend's own read does, unretried.
            final var storage = new MemoryStorage();
            publish(storage, MEMORY, 0);
            ok(storage.publish(ok(MEMORY.child("metadata/v1.metadata.json")), new byte[0]));
            final var backend = IcebergBackend.filesystem(QUICK);
            failsWith(backend.current(storage, MEMORY, false), Kind.CORRUPT);
            final var previous = new ArrayList<Long>();
            failsWith(backend.commit(storage, MEMORY, build(MEMORY, previous), false), Kind.CORRUPT);
            assertEquals(List.of(), previous);
        }
    }

    // --- the registry ----------------------------------------------------------------------------------------------

    @Nested
    class Registry {

        @Test
        void testTheCatalogBackendRecordsAndResolvesThePointer() {
            final var backend = IcebergBackend.catalog(registry, QUICK);
            assertEquals(0L, ok(backend.commit(local, root, build(root), false)));
            assertEquals(1L, ok(backend.commit(local, root, build(root), false)));
            final var entry = ok(registry.lookup(root.toString())).orElseThrow();
            assertEquals(1L, entry.version());
            assertEquals(Optional.of("v1.metadata.json"), entry.pointer());
            final var current = ok(backend.current(local, root, false)).orElseThrow();
            assertEquals(1L, current.version());
            assertEquals("c1", ((Map<?, ?>) ((List<?>) ((Map<?, ?>) ((List<?>) current.json().get("schemas"))
                    .getFirst()).get("fields")).getFirst()).get("name"));
        }

        @Test
        void testTheCatalogResolvesThePointerWithoutTheListing() {
            ok(IcebergBackend.catalog(registry, QUICK).commit(local, root, build(root), false));
            // A later file the registry does not name is not listed: the pointer alone decides.
            publish(local, root, 1);
            assertEquals(0L, version(IcebergCatalog.catalog(registry), local, root));
            assertEquals(1L, version(IcebergCatalog.filesystem(), local, root));
        }

        @Test
        void testTheCatalogAdoptsAnExistingTable() {
            ok(IcebergBackend.locked(QUICK, null).commit(local, root, build(root), false));
            ok(IcebergBackend.locked(QUICK, null).commit(local, root, build(root), false));
            assertTrue(ok(registry.lookup(root.toString())).isEmpty());
            final var backend = IcebergBackend.catalog(registry, QUICK);
            assertEquals(1L, version(IcebergCatalog.catalog(registry), local, root));
            final var previous = new ArrayList<Long>();
            assertEquals(2L, ok(backend.commit(local, root, build(root, previous), false)));
            assertEquals(List.of(1L), previous);
            assertEquals(2L, ok(registry.lookup(root.toString())).orElseThrow().version());
        }

        @Test
        @Timeout(20)
        void testACommitToAReservedTableWaitsAndTimesOut() {
            ok(registry.guarded(root.toString(), transaction -> {
                transaction.reserve(root.toString(), "tx1", 0);
                return Result.ok(null);
            }));
            final var error = failsWith(IcebergBackend.catalog(registry, QUICK, Duration.ofMillis(200))
                    .commit(local, root, build(root), false), Kind.TIMEOUT);
            assertTrue(error.message().contains("reserved by transaction tx1"), error::message);
            assertEquals(Optional.empty(), ok(registry.lookup(root.toString())));
        }

        @Test
        void testAFreshTableHasNoCurrent() {
            assertTrue(ok(IcebergCatalog.catalog(registry).current(local, root, false)).isEmpty());
        }

        @Test
        void testACorruptRegistryIsCorrupt() throws Exception {
            Files.writeString(directory.resolve("registry.json"), "[1]");
            failsWith(IcebergCatalog.catalog(registry).current(local, root, false), Kind.CORRUPT,
                    "Corrupt catalog registry");
            failsWith(IcebergBackend.catalog(registry, QUICK).commit(local, root, build(root), false),
                    Kind.CORRUPT);
        }

        @Test
        void testTheRegistryIsRefusedOffLocalStorage() {
            final var storage = new MemoryStorage();
            failsWith(IcebergCatalog.catalog(registry).current(storage, MEMORY, false), Kind.UNSUPPORTED, REFUSED);
            final var backend = IcebergBackend.catalog(registry, QUICK);
            failsWith(backend.current(storage, MEMORY, false), Kind.UNSUPPORTED, REFUSED);
            failsWith(backend.commit(storage, MEMORY, build(MEMORY), false), Kind.UNSUPPORTED, REFUSED);
        }
    }

    // --- the default, the reader and the fixed catalog -------------------------------------------------------------

    @Nested
    class Choice {

        @Test
        void testTheDefaultBackendIsLockedOnLocalStorage() {
            final var defaults = new IcebergBackend.Retries(60, Duration.ofMillis(25), Duration.ofSeconds(1),
                    Duration.ofSeconds(10));
            assertEquals(new Backends.Locked(defaults, null), Backends.of(IcebergOptions.defaults(), local));
            assertEquals(new Backends.Filesystem(defaults), Backends.of(IcebergOptions.defaults(),
                    new MemoryStorage()));
        }

        @Test
        void testTheOptionsBackendWins() {
            final var backend = IcebergBackend.catalog(registry, QUICK);
            final var options = IcebergOptions.builder().backend(backend).build();
            assertSame(backend, Backends.of(options, local));
            assertSame(backend, Backends.of(options, new MemoryStorage()));
        }

        @Test
        void testTheReaderReadsThroughTheOptionsBackend() {
            ok(IcebergBackend.catalog(registry, QUICK).commit(local, root, build(root), false));
            publish(local, root, 1);
            final var pinned = IcebergOptions.builder().backend(IcebergBackend.catalog(registry, QUICK)).build();
            assertEquals("c0", ok(new IcebergReader(pinned).schema(local, root)).fields().getFirst().name());
            assertEquals("c1", ok(new IcebergReader(IcebergOptions.defaults()).schema(local, root)).fields()
                    .getFirst().name());
        }

        @Test
        void testTheFixedCatalogAlwaysGivesItsMetadata() {
            final var storage = new MemoryStorage();
            publish(storage, MEMORY, 0);
            final var metadata = ok(IcebergCatalog.filesystem().current(storage, MEMORY, false)).orElseThrow();
            final var fixed = Backends.fixed(metadata);
            publish(storage, MEMORY, 1);
            assertSame(metadata, ok(fixed.current(storage, MEMORY, false)).orElseThrow());
            assertSame(metadata, ok(fixed.current(new MemoryStorage(), MEMORY, true)).orElseThrow());
        }
    }

    // --- one named metadata file ----------------------------------------------------------------------------------

    @Nested
    class Named {

        private Location file(final String name) {
            return ok(MEMORY.child("metadata/" + name));
        }

        @Test
        void testTheNamedFileIsCurrentNotTheHighest() {
            final var storage = new MemoryStorage();
            publish(storage, MEMORY, 0);
            publish(storage, MEMORY, 1);
            final var named = IcebergBackend.file(file("v0.metadata.json"));
            final var metadata = ok(named.current(storage, MEMORY, false)).orElseThrow();
            assertEquals(0, metadata.version());
            assertEquals(file("v0.metadata.json").toString(), metadata.file());
            final var options = IcebergOptions.builder().backend(named).build();
            assertEquals("c0", ok(new IcebergReader(options).schema(storage, MEMORY)).fields().getFirst().name());
            assertEquals("c1", ok(new IcebergReader(IcebergOptions.defaults()).schema(storage, MEMORY)).fields()
                    .getFirst().name());
        }

        @Test
        void testTheOtherCatalogsNameGivesTheVersion() {
            final var storage = new MemoryStorage();
            final var name = "00003-6a59a7de-fb4a-cb7d-f3ac-3a437e33aa28.metadata.json";
            ok(storage.publish(file(name), metadata(MEMORY, 3).getBytes(StandardCharsets.UTF_8)));
            assertEquals(3, ok(IcebergBackend.file(file(name)).current(storage, MEMORY, false)).orElseThrow()
                    .version());
        }

        @Test
        void testAFileThatIsNotMetadataIsRefused() {
            final var storage = new MemoryStorage();
            publish(storage, MEMORY, 0);
            failsWith(IcebergBackend.file(file("snap-1.avro")).current(storage, MEMORY, false), Kind.INVALID,
                    "Not an Iceberg metadata file name");
            failsWith(IcebergBackend.file(file("v7.metadata.json")).current(storage, MEMORY, false), Kind.MISSING);
            final var other = Location.parse("mem://test/other/metadata/v0.metadata.json").value();
            ok(storage.publish(other, metadata(MEMORY, 0).getBytes(StandardCharsets.UTF_8)));
            failsWith(IcebergBackend.file(other).current(storage, MEMORY, false), Kind.DENIED);
        }

        @Test
        void testItDoesNotCommit() {
            final var storage = new MemoryStorage();
            publish(storage, MEMORY, 0);
            failsWith(IcebergBackend.file(file("v0.metadata.json")).commit(storage, MEMORY, build(MEMORY), false),
                    Kind.UNSUPPORTED, "does not commit");
            assertEquals(1, storage.list(ok(MEMORY.child("metadata"))).count());
        }
    }
}
