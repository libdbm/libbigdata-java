package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.internal.StorageInternals;
import com.libdbm.bigdata.storage.s3.internal.Request;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A bucket is a bucket name before any request is signed: an authority that would move the request's host (a query,
 * a fragment, user information or a port) is INVALID and nothing is sent, in either addressing style.
 */
class BucketTests {

    /**
     * A storage whose transport records each request and fails it.
     */
    private static S3Storage storage(final boolean path, final List<Request> sent) {
        return new S3Storage(S3Options.builder().region("us-east-1").credentials(new Credentials("AKID", "TOPSECRET"))
                .endpoint(URI.create("https://s3.us-east-1.amazonaws.com")).path(path).retries(0).build(),
                (request, timeout) -> {
                    sent.add(request);
                    return Result.fail(Kind.IO, "offline");
                });
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3://attacker.com?x/key", "s3://attacker.com#/key", "s3://user@attacker.com/key",
            "s3://169.254.169.254:80/key", "s3://a b/key", "s3://a%2Fb/key"})
    void testABucketThatIsNotABucketNameIsRefusedUnsent(final String text) {
        for (final var path : List.of(false, true)) {
            final var sent = new ArrayList<Request>();
            final var location = Location.parse(text);
            assertTrue(location.ok(), text);
            final var result = storage(path, sent).stat(location.value());
            assertFalse(result.ok(), text);
            assertEquals(Kind.INVALID, result.error().kind(), result.error().message());
            assertTrue(sent.isEmpty(), text);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"bucket", "my.bucket-1", "Legacy_Bucket"})
    void testABucketNameIsSentToItsHost(final String bucket) {
        final var sent = new ArrayList<Request>();
        assertEquals(Kind.IO, storage(true, sent).stat(Location.parse("s3://" + bucket + "/key").value()).error()
                .kind());
        assertEquals("s3.us-east-1.amazonaws.com", sent.getFirst().uri().getHost());
        if (!bucket.contains("_")) {
            sent.clear();
            storage(false, sent).stat(Location.parse("s3://" + bucket + "/key").value());
            assertEquals(bucket + ".s3.us-east-1.amazonaws.com", sent.getFirst().uri().getHost());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {".", ".."})
    void testABucketOfOnlyDotsIsRefusedUnsent(final String bucket) {
        // Made without parsing, which refuses it too: as a path-style bucket it would leave the endpoint's prefix.
        final var location = StorageInternals.access().location("s3", bucket, "other/key");
        for (final var path : List.of(false, true)) {
            final var sent = new ArrayList<Request>();
            final var result = storage(path, sent).stat(location);
            assertEquals(Kind.INVALID, result.error().kind(), result.error().message());
            assertTrue(sent.isEmpty(), bucket);
        }
    }
}
