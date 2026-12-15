package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.storage.internal.Paths;
import com.libdbm.bigdata.storage.internal.References;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Location}: parsing, relative locations, and the resolution of file references.
 */
class LocationTests {

    private static Location parsed(final String text) {
        return Location.parse(text).value();
    }

    private static Location parsed(final String text, final Paths paths) {
        return References.parse(text, paths).value();
    }

    // Location.parse

    @Test
    void testAPlainAbsolutePathIsAFileLocation() {
        final var location = parsed("/data/t/part.parquet");
        assertEquals("file", location.scheme());
        assertEquals("", location.authority());
        assertEquals(Paths.HOST.normalize("/data/t/part.parquet"), location.path());
    }

    @Test
    void testARelativePathStaysRelativeAndIsNormalized() {
        final var location = parsed("data/./t/../u");
        assertEquals("file", location.scheme());
        assertEquals(Paths.HOST.normalize("data/u"), location.path());
    }

    @Test
    void testAFileURIIsAFileLocation() {
        assertEquals(parsed("/data/t"), parsed("file:///data/t"));
    }

    @Test
    void testAnObjectStoreURIKeepsItsAuthorityAndKey() {
        final var location = parsed("s3://bucket/a/b.parquet");
        assertEquals("s3", location.scheme());
        assertEquals("bucket", location.authority());
        assertEquals("a/b.parquet", location.path());
    }

    @Test
    void testTheSchemeIsCaseInsensitive() {
        assertEquals(parsed("s3://bucket/k"), parsed("S3://bucket/k"));
    }

    @Test
    void testATrailingSlashIsDropped() {
        assertEquals(parsed("mem://store/a"), parsed("mem://store/a/"));
        assertEquals("", parsed("mem://store/").path());
        assertEquals("", parsed("mem://store").path());
    }

    @Test
    void testRejectsInvalidLocations() {
        for (final var text : List.of("s3://b/../k", "s3://b/a/..", "s3://b//k", "mem://n/./k", "s3:///k",
                "file://host/k", "", "1x://b/k")) {
            assertEquals(Kind.INVALID, Location.parse(text).error().kind(), text);
        }
    }

    // Location.parse of a file URI

    @Test
    void testAWindowsFileURIIsTheDrivePath() {
        for (final var text : List.of("file:///C:/lake/x.parquet", "file://localhost/C:/lake/x.parquet")) {
            assertEquals("C:\\lake\\x.parquet", parsed(text, Paths.WINDOWS).path(), text);
        }
        assertEquals("c:\\lake\\x.parquet", parsed("file:///c:/lake/x.parquet", Paths.WINDOWS).path());
    }

    @Test
    void testAPOSIXFileURIIsTheAbsolutePath() {
        assertEquals("/data/x", parsed("file:///data/x", Paths.POSIX).path());
        assertEquals(Location.file("/data/x"), parsed("file:///data/x"));
    }

    @Test
    void testAWindowsReferenceParsesAndWritesBackUnchanged() {
        // What the Iceberg metadata log does with a table's own `_file`.
        final var reference = "file:///C:/lake/t/metadata/v0.metadata.json";
        final var location = parsed(reference, Paths.WINDOWS);
        assertEquals("C:\\lake\\t\\metadata\\v0.metadata.json", location.path());
        assertEquals(reference, References.fileURI(location.path(), Paths.WINDOWS));
    }

    @Test
    void testAFileURINamingAnotherHostIsInvalid() {
        assertEquals(Kind.INVALID, References.parse("file://server/x", Paths.POSIX).error().kind());
    }

    // relative

    @Test
    void testARelativePathUnderAnObjectStoreRootIsAKey() {
        assertEquals(parsed("mem://lake/dir/x.parquet"),
                References.relative(parsed("mem://lake"), "dir/x.parquet", Paths.WINDOWS).value());
        assertEquals(Kind.INVALID,
                References.relative(parsed("mem://lake"), "../x.parquet", Paths.WINDOWS).error().kind());
    }

    @Test
    void testARelativePathUnderAFileRootJoinsIt() {
        assertEquals(parsed("/data/x.parquet"),
                References.relative(parsed("/data"), "dir/../x.parquet", Paths.POSIX).value());
    }

    // Location.file

    @Test
    void testFileIsTheNormalizedLocalPath() {
        assertEquals(parsed("/data/x.parquet"), Location.file("/data/./t/../x.parquet"));
        assertEquals("a/b", Location.file("a/b").path());
        assertEquals("file", Location.file("a/b").scheme());
    }

    @Test
    void testFileTakesAURILikeTextAsAPathNotAURI() {
        assertEquals("file", Location.file("s3://b/k").scheme());
    }

    @Test
    void testAnEmptyFilePathIsAnArgumentError() {
        assertThrows(IllegalArgumentException.class, () -> Location.file(""));
    }

    // Location navigation

    @Test
    void testChildParentAndNameOnAnObjectStoreLocation() {
        final var root = parsed("s3://bucket/table");
        final var file = root.child("_delta_log/00000.json").value();
        assertEquals("table/_delta_log/00000.json", file.path());
        assertEquals("00000.json", file.name());
        assertEquals(root.child("_delta_log").value(), file.parent());
        assertEquals(parsed("s3://bucket"), parsed("s3://bucket").parent());
    }

    @Test
    void testChildOnAFileLocationJoinsAndNormalizes() {
        final var root = parsed("/data/table");
        assertEquals(Paths.HOST.normalize("/data/table/a/b"), root.child("a/b").value().path());
        assertEquals(root, root.child("a/b").value().parent().parent());
    }

    @Test
    void testChildRejectsTraversalOnAnObjectStoreLocation() {
        assertEquals(Kind.INVALID, parsed("s3://bucket/t").child("../escape").error().kind());
    }

    @Test
    void testChildRejectsAnAbsoluteName() {
        assertEquals(Kind.INVALID, parsed("/data/t").child("/etc/passwd").error().kind());
    }

    @Test
    void testToStringRoundTripsThroughParse() {
        for (final var text : List.of("s3://bucket/a/b", "mem://store", "/data/t")) {
            assertEquals(parsed(text), parsed(parsed(text).toString()), text);
        }
    }

    @Test
    void testStemIsTheNameWithoutItsExtension() {
        assertEquals("sales", parsed("/data/sales.csv").stem());
        assertEquals("foo.bar", parsed("a/foo.bar.csv").stem());
        assertEquals("x", parsed("s3://b/k/x.parquet").stem());
    }

    // Location.contains

    @Test
    void testContainsIsASegmentBoundaryPrefixCheck() {
        final var root = parsed("s3://bucket/a/b");
        assertTrue(root.contains(parsed("s3://bucket/a/b")));
        assertTrue(root.contains(parsed("s3://bucket/a/b/c")));
        assertFalse(root.contains(parsed("s3://bucket/a/bc")));
        assertFalse(root.contains(parsed("s3://bucket/a")));
    }

    @Test
    void testTheStoreRootContainsEveryKeyInIt() {
        assertTrue(parsed("mem://n").contains(parsed("mem://n/x/y")));
    }

    @Test
    void testDifferentSchemesOrAuthoritiesNeverContainEachOther() {
        assertFalse(parsed("s3://a/k").contains(parsed("s3://b/k")));
        assertFalse(parsed("s3://a/k").contains(parsed("mem://a/k/x")));
    }

    @Test
    void testFileLocationsCompareByNormalizedPath() {
        final var root = parsed("/data/t");
        assertTrue(root.contains(parsed("/data/t/x/../y")));
        assertFalse(root.contains(parsed("/data/tt")));
        assertFalse(root.contains(parsed("/data/t/../u")));
    }

    // Location.resolve

    @Test
    void testARelativeReferenceIsDecodedAndJoinedUnderTheRoot() {
        assertEquals(Optional.of(parsed("/data/t/city=50%25/part.parquet")),
                parsed("/data/t").resolve("city=50%2525/part.parquet", true).value());
        assertEquals(Optional.of(parsed("s3://b/t/a b/part.parquet")),
                parsed("s3://b/t").resolve("a%20b/part.parquet", true).value());
    }

    @Test
    void testAnUndecodedReferenceIsTakenLiterally() {
        assertEquals(Optional.of(parsed("/data/t/a%20b")), parsed("/data/t").resolve("a%20b", false).value());
    }

    @Test
    void testAFileURIInAnyFormIsItsPath() {
        for (final var text : List.of("file:/x/y", "file:///x/y", "file://localhost/x/y")) {
            assertEquals(Optional.of(parsed("/x/y")), parsed("/data/t").resolve(text, true).value(), text);
        }
    }

    @Test
    void testAFileURIOnAnotherHostIsNotAddressable() {
        assertEquals(Optional.empty(), parsed("/data/t").resolve("file://remote/x", true).value());
    }

    @Test
    void testAnAbsoluteURIOfAnotherSchemeIsParsed() {
        assertEquals(Optional.of(parsed("s3://b/k/x.parquet")),
                parsed("/data/t").resolve("s3://b/k/x.parquet", true).value());
    }

    @Test
    void testAParentSegmentUnderAnObjectStoreRootIsDenied() {
        assertEquals(Kind.DENIED, parsed("s3://b/t").resolve("../u/x.parquet", true).error().kind());
    }

    @Test
    void testAnAbsolutePathReferenceIsDecodedAndKept() {
        assertEquals(Optional.of(parsed("/abs/a b.parquet")),
                parsed("/data/t").resolve("/abs/a%20b.parquet", true).value());
    }

    @Test
    void testMalformedPercentEncodingIsCorrupt() {
        // Each is a malformed escape or invalid UTF-8, and is corrupt.
        for (final var text : List.of("a%zz", "a%2", "%", "%ff", "%C3", "%e2%82", "\ud800%20")) {
            assertEquals(Kind.CORRUPT, parsed("/data/t").resolve(text, true).error().kind(), text);
        }
        assertEquals(Optional.of(parsed("/data/t/a+b/\u00e9")), parsed("/data/t").resolve("a+b/%C3%a9", true).value());
    }

    @Test
    void testUnencodedNonASCIICharactersBesideEscapesAreKept() {
        // Spark leaves non-ASCII characters unencoded in Delta paths, so they are kept beside an escape.
        assertEquals(Optional.of(parsed("/data/t/city=Z\u00fcrich x/part.parquet")),
                parsed("/data/t").resolve("city=Z\u00fcrich%20x/part.parquet", true).value());
        assertEquals(Optional.of(parsed("/data/t/\u0141 \ud83d\ude00")),
                parsed("/data/t").resolve("\u0141%20\ud83d\ude00", true).value());
        assertEquals(Optional.of(parsed("s3://b/t/\u00e9 \u00e9")),
                parsed("s3://b/t").resolve("\u00e9%20%C3%A9", true).value());
    }

    // file references

    @Test
    void testAPOSIXPathIsFileSlashSlashPlusThePathAndReadsBack() {
        assertEquals("file:///data/t/x.parquet", References.fileURI("/data/t/x.parquet", Paths.POSIX));
        assertEquals(Optional.of("/data/t/x.parquet"),
                References.filePath("file:///data/t/x.parquet", false, Paths.POSIX).value());
    }

    @Test
    void testAWindowsDrivePathIsAFileURIWithForwardSlashes() {
        assertEquals("file:///C:/lake/t/x.parquet", References.fileURI("C:\\lake\\t\\x.parquet", Paths.WINDOWS));
    }

    @Test
    void testAWindowsFileURIReadsBackAsTheDrivePath() {
        for (final var reference : List.of("file:///C:/lake/t/x.parquet", "file:/C:/lake/t/x.parquet",
                "file://localhost/C:/lake/t/x.parquet")) {
            assertEquals(Optional.of("C:\\lake\\t\\x.parquet"),
                    References.filePath(reference, false, Paths.WINDOWS).value(), reference);
        }
    }

    @Test
    void testAWindowsPathRoundTripsLiterallySpacesAndPercentKept() {
        final var path = "C:\\a b\\c%20d.parquet";
        assertEquals(Optional.of(path),
                References.filePath(References.fileURI(path, Paths.WINDOWS), false, Paths.WINDOWS).value());
    }

    // Location.within

    @Test
    void testWithinIsTheForwardSlashPathBelowTheRoot() {
        assertEquals(Optional.of("a/b.parquet"), parsed("/data/t").within(parsed("/data/t/a/b.parquet")));
        assertEquals(Optional.of("a/b"), parsed("s3://b/t").within(parsed("s3://b/t/a/b")));
        assertEquals(Optional.of("a"), parsed("mem://n").within(parsed("mem://n/a")));
    }

    @Test
    void testWithinIsEmptyForTheRootAndAbsentOutsideIt() {
        assertEquals(Optional.of(""), parsed("s3://b/t").within(parsed("s3://b/t")));
        assertEquals(Optional.empty(), parsed("s3://b/t").within(parsed("s3://b/u/x")));
        assertEquals(Optional.empty(), parsed("/data/t").within(parsed("/data/tt/x")));
    }

    // Location equality

    @Test
    void testEqualLocationsHaveEqualHashCodes() {
        assertEquals(parsed("s3://b/k").hashCode(), parsed("s3://b/k").hashCode());
        assertNotEquals(parsed("s3://b/j"), parsed("s3://b/k"));
    }

    @Test
    void testAPathHoldingANULIsRefused() {
        final var thrown = assertThrows(IllegalArgumentException.class, () -> Location.file("a\0b"));
        assertEquals("The path holds a NUL character", thrown.getMessage());
        for (final var text : List.of("a\0b", "/x/a\0b", "s3://b/a\0b", "file:///a\0b")) {
            final var error = Location.parse(text).error();
            assertEquals(Kind.INVALID, error.kind(), text);
            assertEquals("A location cannot hold a NUL character", error.message(), text);
        }
    }

    @Test
    void testAnAuthorityOfOnlyDotsIsRefused() {
        // As a path-style bucket, "." or ".." would climb out of the endpoint's prefix.
        for (final var text : List.of("s3://../other/key", "s3://./key", "mem://.../key")) {
            final var error = Location.parse(text).error();
            assertEquals(Kind.INVALID, error.kind(), text);
            assertEquals("Invalid authority in location \"" + text + "\"", error.message(), text);
        }
        assertEquals("s3://.a./key", Location.parse("s3://.a./key").value().toString());
    }
}
