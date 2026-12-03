package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.s3.internal.Reply;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.err;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.storage.s3.FakeS3.at;
import static com.libdbm.bigdata.storage.s3.ReadTests.bytes;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the listing of an {@link S3Storage}: its entries, pages and errors mapped to kinds, and keys decoded only when
 * the reply says it encoded them.
 */
class ListTests {

    private FakeS3 fake;
    private S3Storage storage;

    private static List<Result<Entry, ErrorDetails>> all(final S3Storage storage, final boolean recursive) {
        try (var entries = storage.list(at("p"), recursive)) {
            return entries.toList();
        }
    }

    private static List<String> names(final S3Storage storage, final boolean recursive) {
        return all(storage, recursive).stream().map(entry -> at("p").within(ok(entry).location()).orElseThrow()
                + (ok(entry).directory() ? "/" : "")).sorted().toList();
    }

    private static ErrorDetails first(final S3Storage storage) {
        try (var entries = storage.list(at("p"))) {
            return err(entries.findFirst().orElseThrow());
        }
    }

    /**
     * A ListObjectsV2 page of {@code keys}, naming the URL encoding as a store does.
     */
    private static Result<Reply, ErrorDetails> page(
            final List<String> keys, final String token, final boolean sizes) {
        final var body = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>"
                + "<EncodingType>url</EncodingType>");
        for (final var key : keys) {
            body.append("<Contents><Key>").append(key).append("</Key>").append(sizes ? "<Size>1</Size>" : "")
                    .append("<LastModified>2024-01-01T00:00:00Z</LastModified></Contents>");
        }
        body.append("<IsTruncated>").append(token != null).append("</IsTruncated>");
        if (token != null && !token.isEmpty()) {
            body.append("<NextContinuationToken>").append(token).append("</NextContinuationToken>");
        }
        return FakeS3.reply(200, body.append("</ListBucketResult>").toString());
    }

    private static ErrorDetails failure(final List<Result<Entry, ErrorDetails>> entries) {
        return entries.stream().filter(entry -> entry instanceof Err).map(Result::error).findFirst().orElseThrow();
    }

    @BeforeEach
    void setup() {
        fake = new FakeS3(2, true);
        storage = fake.storage("http://store.test:9000", true, 2);
    }

    /**
     * The objects the listing tests read.
     */
    private void seed() {
        for (final var key : new String[]{"p/a.bin", "p/b c.bin", "p/x+y=z.bin", "p/é.bin", "p/d/e.bin",
                "p/d/f/g.bin", "q/h.bin"}) {
            ok(storage.publish(at(key), bytes("x")));
        }
    }

    @Test
    void testFlatAcrossPagesWithCommonPrefixes() {
        seed();
        assertEquals(List.of("a.bin", "b c.bin", "d/", "x+y=z.bin", "é.bin"), names(storage, false));
        assertEquals(3, fake.log().stream().filter(line -> line.contains("list-type")).count());
    }

    @Test
    void testRecursiveWithNoPrefixes() {
        seed();
        assertEquals(List.of("a.bin", "b c.bin", "d/e.bin", "d/f/g.bin", "x+y=z.bin", "é.bin"), names(storage, true));
    }

    @Test
    void testSkipsFolderMarkers() {
        seed();
        for (final var key : new String[]{"p/", "p/d/"}) {
            fake.put(key, new FakeS3.Stored(new byte[0], "\"x\"", Instant.now()));
        }
        assertEquals(5, names(storage, false).size());
        assertEquals(List.of("a.bin", "b c.bin", "d/e.bin", "d/f/g.bin", "x+y=z.bin", "é.bin"), names(storage, true));
    }

    @Test
    void testAMissingPrefixListsNothing() {
        seed();
        try (var entries = storage.list(at("none"))) {
            assertEquals(0, entries.count());
        }
    }

    /**
     * A storage on a fresh fake: retries 1, the fake's default page.
     */
    private S3Storage requests() {
        fake = new FakeS3();
        return fake.storage("http://store.test:9000", true, 1);
    }

    @Test
    void testTheListingHelpersReadEveryPage() {
        final var storage = requests();
        for (var i = 0; i < 5; i++) {
            ok(storage.publish(at("p/" + i), bytes(Integer.toString(i))));
        }
        assertEquals(5, all(storage, true).size());
    }

    @Nested
    class ErrorsMapToKinds {

        @ParameterizedTest(name = "{0} {1} is {2}")
        @CsvSource({"403, AccessDenied, DENIED", "403, SignatureDoesNotMatch, DENIED",
                "403, InvalidAccessKeyId, DENIED", "404, NoSuchBucket, MISSING", "400, InvalidArgument, INVALID",
                "400, EntityTooLarge, LIMIT", "400, Weird, IO"})
        void testStatusCodeIsKind(final int status, final String code, final Kind kind) {
            fake.fault(request -> FakeS3.error(status, code));
            final var listed = first(storage);
            assertEquals(kind, listed.kind());
            assertTrue(listed.message().contains(code));
            assertFalse(listed.message().contains("TOPSECRET"));
        }

        @Test
        void testASkewedClockSaysSo() {
            fake.fault(request -> FakeS3.error(403, "RequestTimeTooSkewed"));
            final var listed = first(storage);
            assertEquals(Kind.IO, listed.kind());
            assertTrue(listed.message().contains("clock"));
        }

        @Test
        void testAResponseWithADTDIsRefused() {
            fake.fault(request -> FakeS3.reply(200, "<?xml version=\"1.0\"?><!DOCTYPE x [<!ENTITY a \"b\">]>"
                    + "<ListBucketResult></ListBucketResult>"));
            final var listed = first(storage);
            assertEquals(Kind.IO, listed.kind());
            assertTrue(listed.message().contains("DOCTYPE is disallowed"), listed.message());
        }
    }

    @Nested
    class AListing {

        @Test
        void testWithATruncatedPageAndNoTokenFails() {
            final var storage = requests();
            fake.fault(request -> page(List.of("p/a"), "", true));
            assertEquals(Kind.IO, failure(all(storage, true)).kind());
        }

        @Test
        @Timeout(5)
        void testGivenATokenItWasAlreadyGivenFails() {
            final var storage = requests();
            fake.fault(request -> page(List.of("p/a"), "again", true));
            // At most a thousand entries, so a listing that never ends fails rather than runs on.
            try (var entries = storage.list(at("p"), true)) {
                assertTrue(failure(entries.limit(1000).toList()).message().contains("repeated"));
            }
        }

        @Test
        void testOfAPageMissingASizeFailsAsUnreadable() {
            final var storage = requests();
            fake.fault(request -> page(List.of("p/a"), null, false));
            assertTrue(failure(all(storage, true)).message().contains("unreadable"));
        }

        @Test
        void testOfAKeyWithABadEscapeFailsAsUnreadable() {
            final var storage = requests();
            fake.fault(request -> page(List.of("p/%zz"), null, true));
            assertTrue(failure(all(storage, true)).message().contains("unreadable"));
        }
    }

    /**
     * Keys decoded only when the reply says it encoded them.
     */
    @Nested
    class EncodedKeys {

        private static final List<String> KEYS = List.of("100%.bin", "50%25.bin", "a b.bin",
                "x+y=z.bin", "é.bin");

        @Test
        void testAStoreIgnoringTheEncodingListsItsKeysAsTheyAre() {
            fake = new FakeS3(2, false);
            final var storage = fake.storage("http://store.test:9000", true, 2);
            for (final var key : KEYS) {
                ok(storage.publish(at("p/" + key), bytes("x")));
            }
            assertEquals(KEYS, names(storage, true));
            assertEquals(KEYS, names(storage, false));
        }

        @Test
        void testAStoreNamingTheEncodingListsTheSameKeys() {
            for (final var key : KEYS) {
                ok(storage.publish(at("p/" + key), bytes("x")));
            }
            assertEquals(KEYS, names(storage, true));
        }

        @Test
        void testABadEscapeIsUnreadableWithItsReason() {
            final var storage = requests();
            for (final var reason : new String[][]{{"p/%zz", "Invalid URL encoding"}, {"p/%", "Truncated URI"},
                    {"p/%ff", "Invalid UTF-8 byte"}, {"p/é%20", "Illegal percent encoding in URI"}}) {
                fake.fault(request -> page(List.of(reason[0]), null, true));
                assertEquals("S3 list of s3://bucket/p returned an unreadable response: " + reason[1],
                        failure(all(storage, true)).message());
            }
        }
    }
}
