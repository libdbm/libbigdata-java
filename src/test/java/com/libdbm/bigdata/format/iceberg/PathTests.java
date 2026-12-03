package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.internal.Metadata;
import com.libdbm.bigdata.format.iceberg.internal.Paths;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.Objects;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * {@link Paths}: each reference form, re-rooting at either directory, confinement, {@code external}, a foreign host,
 * and both fixtures' recorded paths.
 */
class PathTests {

    private MemoryStorage storage;
    private Location root;

    private static ErrorDetails fails(final Runnable body, final Kind kind) {
        final var error = assertThrows(Malformed.class, body::run).details();
        assertEquals(kind, error.kind(), error.message());
        return error;
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
        root = Location.parse("mem://test/t").value();
    }

    private Location put(final String name) {
        final var location = Location.parse(name).value();
        ok(storage.publish(location, new byte[]{1}));
        return location;
    }

    @Nested
    class References {

        @Test
        void testALocalLocationIsAFileURI() {
            assertEquals("file:///data/t/metadata/v1.metadata.json",
                    Paths.reference(Location.file("/data/t/metadata/v1.metadata.json")));
        }

        @Test
        void testAnotherLocationIsItsText() {
            assertEquals("mem://test/t/data/f.parquet", Paths.reference(root.child("data/f.parquet").value()));
            assertEquals("s3://bucket/t", Paths.reference(Location.parse("s3://bucket/t").value()));
        }

        @Test
        void testARelativeLocalPathIsMadeAbsolute() {
            final var current = System.getProperty("user.dir");
            assertEquals(Location.file(Path.of(current, "t", "x").toString()),
                    Paths.absolute(Location.file("t/x")));
            assertEquals("file://" + Path.of(current, "t").toString().replace('\\', '/'),
                    Paths.reference(Paths.absolute(Location.file("t"))));
        }

        @Test
        void testAnAbsoluteOrRemoteLocationIsKept() {
            assertEquals(Location.file("/data/t"), Paths.absolute(Location.file("/data/t")));
            assertSame(root, Paths.absolute(root));
        }
    }

    @Nested
    class Resolution {

        @Test
        void testAnExistingPathResolvesAsWritten() {
            final var file = put("mem://test/t/data/f.parquet");
            assertEquals(file, Paths.resolve(storage, root, "mem://test/t/data/f.parquet"));
            assertEquals(file, Paths.resolve(storage, root, "data/f.parquet"));
        }

        @Test
        void testARelocatedPathReRootsAtItsMetadataDirectory() {
            final var file = put("mem://test/t/metadata/snap-1.avro");
            assertEquals(file, Paths.resolve(storage, root, "mem://old/wh/ns/t/metadata/snap-1.avro"));
            assertEquals(file, Paths.resolve(storage, root, "file:///tmp/wh/ns/t/metadata/snap-1.avro"));
            assertEquals(file, Paths.resolve(storage, root, "/var/folders/x/ns/t/metadata/snap-1.avro"));
        }

        @Test
        void testARelocatedPathReRootsAtItsDataDirectory() {
            final var file = put("mem://test/t/data/p=1/f.parquet");
            assertEquals(file, Paths.resolve(storage, root, "s3://bucket/wh/t/data/p=1/f.parquet"));
        }

        @Test
        void testTheLastDirectoryOfTheNameIsTheTables() {
            final var file = put("mem://test/t/data/f.parquet");
            put("mem://test/t/data/lake/t/data/g.parquet");
            assertEquals(file, Paths.resolve(storage, root, "file:///data/lake/t/data/f.parquet"));
        }

        @Test
        void testTheDataDirectoryIsTriedWhenTheMetadataCandidateIsAbsent() {
            final var file = put("mem://test/t/data/f.parquet");
            assertEquals(file, Paths.resolve(storage, root, "file:///old/metadata/t/data/f.parquet"));
        }

        @Test
        void testAMissingFileIsReportedAtThePathItClaimed() {
            assertEquals(Location.file("/old/t/data/f.parquet"),
                    Paths.resolve(storage, root, "file:///old/t/data/f.parquet"));
            assertEquals(root.child("data/g.parquet").value(), Paths.resolve(storage, root, "data/g.parquet"));
        }

        @Test
        void testAFileURIOnAnotherHostIsCorrupt() {
            assertEquals("Iceberg path \"file://elsewhere/t/data/f.parquet\" names a file on another host",
                    fails(() -> Paths.resolve(storage, root, "file://elsewhere/t/data/f.parquet"), Kind.CORRUPT)
                            .message());
        }

        @Test
        void testAPathClimbingOutOfAStoreRootIsDenied() {
            fails(() -> Paths.resolve(storage, root, "../u/data/f.parquet"), Kind.DENIED);
        }
    }

    @Nested
    class Confinement {

        @Test
        void testAPathInsideTheRootIsRead() {
            final var file = put("mem://test/t/data/f.parquet");
            assertEquals(file, Paths.confined(storage, root, "mem://test/t/data/f.parquet", false));
            assertEquals(file, Paths.confined(storage, root, "file:///old/t/data/f.parquet", false));
        }

        @Test
        void testAPathOutsideTheRootIsDenied() {
            put("mem://test/u/x.parquet");
            fails(() -> Paths.confined(storage, root, "mem://test/u/x.parquet", false), Kind.DENIED);
            fails(() -> Paths.confined(storage, root, "file:///old/u/x.parquet", false), Kind.DENIED);
        }

        @Test
        void testExternalPermitsAPathOutsideTheRoot() {
            final var file = put("mem://test/u/x.parquet");
            assertEquals(file, Paths.confined(storage, root, "mem://test/u/x.parquet", true));
        }

        @Test
        void testExternalOnAnotherStorageIsUnsupported() {
            fails(() -> Paths.confined(storage, root, "s3://bucket/u/x.parquet", true), Kind.UNSUPPORTED);
        }

        @Test
        void testALocalOnlyBackendNamesTheStorage() {
            final var error = Paths.unsupported(storage, root);
            assertEquals(Kind.UNSUPPORTED, error.kind());
            assertEquals("This Iceberg backend needs a local table; mem://test/t is on mem storage", error.message());
        }
    }

    @Nested
    class Fixtures {

        private Location fixture(final String name) throws URISyntaxException {
            final var base = Path.of(Objects.requireNonNull(PathTests.class.getResource("README.md")).toURI())
                    .getParent();
            return Location.file(base.resolve(name).toString());
        }

        private void reRooted(final String name) throws URISyntaxException {
            final var local = new LocalStorage();
            final var table = fixture(name);
            final var json = ok(IcebergCatalog.filesystem().current(local, table, false)).orElseThrow().json();
            final var snapshots = Metadata.objects(json, "snapshots", table.toString());
            assertEquals(name.equals("spark_deletes") ? 3 : 2, snapshots.size());
            for (final var snapshot : snapshots) {
                final var recorded = (String) snapshot.get("manifest-list");
                final var found = Paths.confined(local, table, recorded, false);
                assertEquals(table.child("metadata").value().child(recorded.substring(recorded.lastIndexOf('/')
                        + 1)).value(), found);
                ok(local.stat(found)).orElseThrow();
            }
        }

        @Test
        void testThePyicebergFixturesManifestListsReRoot() throws URISyntaxException {
            reRooted("pyiceberg_written");
        }

        @Test
        void testTheSparkFixturesManifestListsReRoot() throws URISyntaxException {
            reRooted("spark_deletes");
        }
    }
}
