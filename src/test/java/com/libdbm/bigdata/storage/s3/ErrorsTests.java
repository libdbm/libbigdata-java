package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.storage.s3.internal.Errors;
import org.junit.jupiter.api.Test;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static com.libdbm.bigdata.storage.s3.FakeS3.at;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The S3 error table, its messages, the transient set retried and the refusal of a DTD, on the kernel itself.
 */
class ErrorsTests {

    private static String error(final String code) {
        return "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>" + code + "</Code><Message>m</Message></Error>";
    }

    @Test
    void testCodesAndStatusesMapToKinds() {
        assertEquals(Kind.MISSING, Errors.kind(400, "NoSuchUpload"));
        assertEquals(Kind.MISSING, Errors.kind(404, null));
        assertEquals(Kind.DENIED, Errors.kind(400, "ExpiredToken"));
        assertEquals(Kind.DENIED, Errors.kind(403, "Weird"));
        assertEquals(Kind.CONFLICT, Errors.kind(412, null));
        assertEquals(Kind.CONFLICT, Errors.kind(409, "ConditionalRequestConflict"));
        assertEquals(Kind.IO, Errors.kind(409, "OperationAborted"));
        assertEquals(Kind.LIMIT, Errors.kind(400, "TooManyParts"));
        assertEquals(Kind.INVALID, Errors.kind(400, "InvalidBucketName"));
        assertEquals(Kind.IO, Errors.kind(500, "InternalError"));
    }

    @Test
    void testAFailureNamesTheOperationTheLocationAndTheCode() {
        final var failure = Errors.failure("list", at("p"), 400, error("InvalidArgument"));
        assertEquals(Kind.INVALID, failure.kind());
        assertEquals("S3 list of s3://bucket/p failed with status 400 (InvalidArgument: m)", failure.message());
        assertEquals("S3 stat of s3://bucket/p failed with status 404", Errors.failure("stat", at("p"), 404, "")
                .message());
        final var skewed = Errors.failure("list", at("p"), 403, error("RequestTimeTooSkewed"));
        assertEquals(Kind.IO, skewed.kind());
        assertEquals("S3 list of s3://bucket/p failed: the local clock differs too much from the server's "
                + "(RequestTimeTooSkewed)", skewed.message());
    }

    @Test
    void testADTDIsRefusedAndOtherTextIsNotXML() {
        failsWith(Errors.parse("<?xml version=\"1.0\"?><!DOCTYPE x [<!ENTITY a \"b\">]><r>&a;</r>"), Kind.IO,
                "S3 response is not XML: DOCTYPE is disallowed");
        failsWith(Errors.parse("<!ENTITY a \"b\"><r/>"), Kind.IO, "S3 response is not XML: ");
        failsWith(Errors.parse("<r>"), Kind.IO, "S3 response is not XML: ");
        assertEquals("r", ok(Errors.parse("<r><k>v</k></r>")).getNodeName());
        assertNull(Errors.details("<html>not s3</html>").code());
        assertNull(Errors.details("<Error>").code());
        assertEquals("SlowDown", Errors.details("<R><Error><Code>SlowDown</Code></Error></R>").code());
    }

    @Test
    void testOnlyTheTransientSetIsRetried() {
        for (final var status : new int[]{500, 502, 503, 504}) {
            assertTrue(Errors.retry(status, null));
        }
        for (final var code : new String[]{"SlowDown", "InternalError", "RequestTimeout"}) {
            assertTrue(Errors.retry(400, code));
        }
        assertFalse(Errors.retry(429, null));
        assertFalse(Errors.retry(400, "InvalidPart"));
    }
}
