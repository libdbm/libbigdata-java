package com.libdbm.bigdata.storage.s3;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.storage.s3.internal.Escapes;
import com.libdbm.bigdata.storage.s3.internal.Signer;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the SigV4 signing of requests and the S3 URI encoding.
 */
class SignerTests {

    /**
     * From "Signature Calculations for the Authorization Header: Transferring Payload in a Single Chunk", Amazon S3
     * API Reference.
     */
    @Nested
    class SigV4SigningAWSS3DocumentationExamples {

        private final Signer signer = new Signer(new Credentials("AKIAIOSFODNN7EXAMPLE",
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"), "us-east-1");
        private final Instant time = Instant.parse("2013-05-24T00:00:00Z");
        private final String empty = Signer.hash(new byte[0], 0, 0);

        private static String signature(final Map<String, String> headers) {
            final var match = Pattern.compile("Signature=([0-9a-f]+)").matcher(headers.get("authorization"));
            assertTrue(match.find());
            return match.group(1);
        }

        private static Map<String, String> headers(final String... pairs) {
            final var headers = new LinkedHashMap<String, String>();
            for (var i = 0; i < pairs.length; i += 2) {
                headers.put(pairs[i], pairs[i + 1]);
            }
            return headers;
        }

        @Test
        void testGETObjectWithARange() {
            final var headers = signer.sign("GET", "/test.txt", Map.of(),
                    headers("host", "examplebucket.s3.amazonaws.com", "range", "bytes=0-9"), empty, time);
            assertEquals("f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41", signature(headers));
            assertTrue(headers.get("authorization")
                    .contains("SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,"));
        }

        @Test
        void testPUTObject() {
            final var body = "Welcome to Amazon S3.".getBytes(StandardCharsets.UTF_8);
            final var headers = signer.sign("PUT", "/test$file.text", Map.of(),
                    headers("host", "examplebucket.s3.amazonaws.com", "date", "Fri, 24 May 2013 00:00:00 GMT",
                            "x-amz-storage-class", "REDUCED_REDUNDANCY"),
                    Signer.hash(body, 0, body.length), time);
            assertEquals("98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd", signature(headers));
        }

        @Test
        void testGETBucketLifecycle() {
            final var headers = signer.sign("GET", "/", Map.of("lifecycle", ""),
                    headers("host", "examplebucket.s3.amazonaws.com"), empty, time);
            assertEquals("fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543", signature(headers));
        }

        @Test
        void testListObjects() {
            final var headers = signer.sign("GET", "/", headers("max-keys", "2", "prefix", "J"),
                    headers("host", "examplebucket.s3.amazonaws.com"), empty, time);
            assertEquals("34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7", signature(headers));
        }

        @Test
        void testASessionTokenIsSentAndSigned() {
            final var temporary = new Signer(new Credentials("AKID", "secret", "token"), "us-east-1");
            final var headers = temporary.sign("GET", "/k", Map.of(), headers("host", "b.s3.amazonaws.com"), empty,
                    time);
            assertEquals("token", headers.get("x-amz-security-token"));
            assertTrue(headers.get("authorization").contains("x-amz-security-token"));
        }
    }

    @Nested
    class S3URIEncoding {

        @Test
        void testKeepsUnreservedCharactersAndEncodesTheRest() {
            assertEquals("a-b_c.d~e", Escapes.encode("a-b_c.d~e"));
            assertEquals("a%20b%2Bc%25d%3De", Escapes.encode("a b+c%d=e"));
            assertEquals("%C3%A9", Escapes.encode("é"));
        }

        @Test
        void testKeepsSlashesInAPathEncodesThemInAQueryValue() {
            assertEquals("a/b%20c", Escapes.path("a/b c"));
            assertEquals("a%2Fb", Escapes.encode("a/b"));
        }

        @Test
        void testAQueryIsSortedByItsEncodedKeys() {
            final var query = new LinkedHashMap<String, String>();
            query.put("prefix", "a b/");
            query.put("max-keys", "2");
            assertEquals("max-keys=2&prefix=a%20b%2F", Escapes.query(query));
        }
    }
}
