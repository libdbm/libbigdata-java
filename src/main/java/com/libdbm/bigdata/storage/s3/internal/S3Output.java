package com.libdbm.bigdata.storage.s3.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * A write to one S3 object. It buffers up to a part and sends one {@code PUT} at commit;
 * past a part it starts a multipart upload, sending each whole part as it fills (a whole part within one write
 * straight from the caller's bytes, uncopied), and completes it at commit. Nothing is visible until the commit
 * succeeds; a failure aborts the upload and is kept, and an abort that fails is logged. The buffer grows to a part as
 * it fills, so a small object costs about its size. A single {@code PUT} or a completion that fails in transport is
 * checked by a {@code HEAD}: it landed when the object's {@code ETag} is the one the write gives (the MD5 of its
 * body, or of its parts' MD5s); a completion lost so is never aborted, since it may have landed or may yet. One
 * output is for one thread.
 */
public final class S3Output implements Output {

    private static final Logger LOGGER = LoggerFactory.getLogger(S3Output.class);

    /**
     * The most parts one multipart upload may have.
     */
    private static final int LIMIT = 10_000;

    private static final Pattern MD5 = Pattern.compile("[0-9a-fA-F]{32}");

    /**
     * The {@code x-amz-server-side-encryption} values of SSE-KMS, under which an object's ETag is not its MD5.
     */
    private static final Set<String> KMS = Set.of("aws:kms", "aws:kms:dsse");

    private final Client client;
    private final Location location;
    private final int part;
    private final List<String> tags = new ArrayList<>();
    private byte[] buffer;
    private int fill;
    private long position;
    private String upload;
    private ErrorDetails failure;
    private boolean done;
    private boolean settled;

    /**
     * A write to {@code location}.
     *
     * @param client   what sends the requests
     * @param location the object
     * @param part     the multipart upload part size
     */
    public S3Output(final Client client, final Location location, final int part) {
        this.client = client;
        this.location = location;
        this.part = part;
    }

    private static String md5(final byte[] bytes, final int count) {
        try {
            final var digest = MessageDigest.getInstance("MD5");
            digest.update(bytes, 0, count);
            return HexFormat.of().formatHex(digest.digest());
        } catch (final NoSuchAlgorithmException error) {
            throw new IllegalStateException("The JDK has no MD5", error);
        }
    }

    private static String escape(final String text) {
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }

    @Override
    public long position() {
        return position;
    }

    @Override
    public Result<Void, ErrorDetails> write(final byte[] bytes) {
        if (failure != null) {
            return Result.err(failure);
        }
        if (done) {
            return Result.fail(Kind.INVALID, "Write after close: " + location);
        }
        position += bytes.length;
        var from = 0;
        // A part begun by earlier writes is filled first; whole parts are then sent from the bytes as they are,
        // uncopied; the rest waits in the buffer.
        if (fill > 0) {
            final var need = part - fill;
            if (bytes.length < need) {
                append(bytes, 0, bytes.length);
                return Result.ok(null);
            }
            append(bytes, 0, need);
            from = need;
            fill = 0;
            final var sent = part(buffer, 0, part);
            if (sent != null) {
                return Result.err(sent);
            }
        }
        while (bytes.length - from >= part) {
            final var sent = part(bytes, from, part);
            if (sent != null) {
                return Result.err(sent);
            }
            from += part;
        }
        if (from < bytes.length) {
            append(bytes, from, bytes.length - from);
        }
        return Result.ok(null);
    }

    /**
     * Appends to the buffer, which grows to at least twice its size, at most a part, when it is too small.
     */
    private void append(final byte[] bytes, final int from, final int count) {
        final var need = fill + count;
        if (buffer == null || buffer.length < need) {
            final var size = (int) Math.min(part, Math.max(need, 2L * (buffer == null ? 0 : buffer.length)));
            buffer = buffer == null ? new byte[size] : Arrays.copyOf(buffer, size);
        }
        System.arraycopy(bytes, from, buffer, fill, count);
        fill += count;
    }

    /**
     * Sends the next part; on a failure, aborts the upload and keeps the failure, which it returns.
     */
    private ErrorDetails part(final byte[] bytes, final int from, final int count) {
        final var sent = send(bytes, from, count);
        if (sent.ok()) {
            return null;
        }
        discard();
        failure = sent.error();
        return failure;
    }

    /**
     * Uploads the next part, starting the upload if needed.
     */
    private Result<Void, ErrorDetails> send(final byte[] bytes, final int from, final int count) {
        if (tags.size() >= LIMIT) {
            return Result.fail(Kind.LIMIT, "S3 create of " + location + " needs more than " + LIMIT + " parts of "
                    + part + " bytes");
        }
        if (upload == null) {
            // Never repeated: a lost reply leaves an upload behind, and a repeat would leave another.
            final var started = client.send(Call.of("create", "POST", location).query(Map.of("uploads", "")));
            if (started instanceof Err<Reply, ErrorDetails>(var error)) {
                // Nothing is written whatever the store did, so the create failed.
                return Result.fail(Kind.IO, error.message(), error.cause());
            }
            final var reply = started.value();
            if (reply.status() != 200) {
                return Result.err(Errors.failure("create", location, reply.status(), reply.text()));
            }
            final var parsed = Errors.parse(reply.text());
            if (!parsed.ok()) {
                return parsed.cast();
            }
            upload = Errors.text(parsed.value(), "UploadId");
            if (upload == null) {
                return Result.fail(Kind.IO, "S3 create of " + location + " got no upload id");
            }
        }
        final var number = tags.size() + 1;
        final var sent = client.send(Call.of("create", "PUT", location)
                .query(Map.of("partNumber", Integer.toString(number), "uploadId", upload)).body(bytes, from, count)
                .idempotent());
        if (!(sent instanceof Ok<Reply, ErrorDetails>(var reply))) {
            return sent.cast();
        }
        final var tag = reply.header("etag");
        if (reply.status() != 200 || tag == null) {
            return Result.err(Errors.failure("create", location, reply.status(), reply.text()));
        }
        tags.add(tag);
        return Result.ok(null);
    }

    @Override
    public Result<Void, ErrorDetails> commit() {
        settled = true;
        if (failure != null) {
            return Result.err(failure);
        }
        if (done) {
            return Result.ok(null);
        }
        done = true;
        final var rest = fill;
        fill = 0;
        if (upload == null) {
            final var body = buffer == null ? new byte[0] : buffer;
            buffer = null;
            final var sent = client.send(Call.of("create", "PUT", location).body(body, 0, rest).idempotent());
            if (sent instanceof Err<Reply, ErrorDetails>(var error)) {
                final var checked = landed("\"" + md5(body, rest) + "\"", true, error);
                if (!checked.ok()) {
                    failure = checked.error();
                }
                return checked;
            }
            final var reply = sent.value();
            if (reply.status() == 200) {
                return Result.ok(null);
            }
            failure = Errors.failure("create", location, reply.status(), reply.text());
            return Result.err(failure);
        }
        if (rest > 0) {
            final var sent = send(buffer, 0, rest);
            if (!sent.ok()) {
                cancel();
                failure = sent.error();
                return sent;
            }
        }
        buffer = null;
        final var completed = complete();
        if (!completed.ok()) {
            failure = completed.error();
        }
        return completed;
    }

    /**
     * Completes the upload, aborting it when the store refuses the completion. A retried completion can find the
     * upload already gone because an earlier attempt completed it, and a completion lost in transport may have
     * completed it; the object's {@code ETag} then tells which, and the upload is not aborted.
     */
    private Result<Void, ErrorDetails> complete() {
        final var parts = new StringBuilder("<CompleteMultipartUpload>");
        for (var i = 0; i < tags.size(); i++) {
            parts.append("<Part><PartNumber>").append(i + 1).append("</PartNumber><ETag>").append(escape(tags.get(i)))
                    .append("</ETag></Part>");
        }
        final var body = parts.append("</CompleteMultipartUpload>").toString().getBytes(StandardCharsets.UTF_8);
        final var sent = client.send(Call.of("create", "POST", location).query(Map.of("uploadId", upload))
                .body(body, 0, body.length).idempotent());
        if (sent instanceof Err<Reply, ErrorDetails>(var error)) {
            final var id = upload;
            upload = null;
            final var checked = landed(tag(), false, error);
            if (!checked.ok()) {
                LOGGER.warn("S3 upload {} of {} was not aborted, as its completion may have landed or may yet; if it"
                        + " does not, its parts stay stored until the bucket's lifecycle removes them: {}", id,
                        location, checked.error().message());
            }
            return checked;
        }
        final var reply = sent.value();
        final var code = Errors.details(reply.text()).code();
        // A completion can fail with status 200 and an error in the body.
        if (reply.status() == 200 && code == null) {
            // Completed: nothing is left to abort.
            upload = null;
            return Result.ok(null);
        }
        final var failed = Errors.failure("create", location, reply.status(), reply.text());
        if ("NoSuchUpload".equals(code)) {
            upload = null;
            return landed(tag(), false, failed);
        }
        cancel();
        return Result.err(failed);
    }

    /**
     * The {@code ETag} this upload's parts produce: the MD5 of the parts' own MD5s, which their ETags give, so no part
     * is hashed here; null when a part's ETag is not an MD5 (an encrypted object's), which cannot tell.
     */
    private String tag() {
        final var digests = new byte[tags.size() * 16];
        for (var i = 0; i < tags.size(); i++) {
            final var hex = tags.get(i).replace("\"", "");
            if (!MD5.matcher(hex).matches()) {
                return null;
            }
            System.arraycopy(HexFormat.of().parseHex(hex), 0, digests, 16 * i, 16);
        }
        return "\"" + md5(digests, digests.length) + "-" + tags.size() + "\"";
    }

    /**
     * Whether a write that failed with {@code error} landed, by a {@code HEAD}: Ok when the object's {@code ETag} is
     * {@code expected}; {@code error} when {@code exact} (a single {@code PUT}, whose ETag is its MD5 unless the store
     * encrypts it with SSE-KMS) and the object is absent or holds another {@code ETag}; INDETERMINATE when the
     * {@code HEAD} fails too, when the object there cannot be told from this write's, or when a completion's object is
     * absent, since the completion may still be under way and land after the check.
     */
    private Result<Void, ErrorDetails> landed(final String expected, final boolean exact, final ErrorDetails error) {
        final var sent = client.send(Call.of("create", "HEAD", location).idempotent());
        if (sent instanceof Ok<Reply, ErrorDetails>(var reply) && (reply.status() == 200 || reply.status() == 404)) {
            // A completion may still be under way when its object is absent, and land after the check.
            if (reply.status() == 404 && exact) {
                return Result.err(error);
            }
            if (reply.status() == 200 && expected != null && expected.equals(reply.header("etag"))) {
                return Result.ok(null);
            }
            if (exact && reply.status() == 200
                    && !KMS.contains(String.valueOf(reply.header("x-amz-server-side-encryption")))) {
                return Result.err(error);
            }
            return Result.fail(Kind.INDETERMINATE, "S3 create of " + location + " may or may not have taken effect: "
                    + error.message() + ", and the object there now may be another's", error.cause());
        }
        final var reason = sent instanceof Err<Reply, ErrorDetails>(var lost) ? lost.message()
                : "S3 create of " + location + " failed with status " + sent.value().status();
        return Result.fail(Kind.INDETERMINATE, "S3 create of " + location + " may or may not have taken effect: "
                + error.message() + ", and the HEAD checking it failed too: " + reason, error.cause());
    }

    /**
     * Aborts the multipart upload, if one started. An abort that fails leaves the upload's parts stored, and billed,
     * until the bucket's lifecycle removes them, so it is logged with the upload id.
     */
    private void cancel() {
        final var id = upload;
        if (id == null) {
            return;
        }
        upload = null;
        final var sent = client.send(Call.of("abort", "DELETE", location).query(Map.of("uploadId", id)).idempotent());
        final var reason = switch (sent) {
            case Err<Reply, ErrorDetails>(var error) -> error.message();
            case Ok<Reply, ErrorDetails>(var reply) when reply.status() / 100 == 2 || reply.status() == 404 -> null;
            case Ok<Reply, ErrorDetails>(var reply) -> Errors.failure("abort", location, reply.status(), reply.text())
                    .message();
        };
        if (reason != null) {
            LOGGER.warn("S3 upload {} of {} could not be aborted; its parts stay stored until it is: {}", id, location,
                    reason);
        }
    }

    /**
     * Aborts the write: a later commit publishes nothing, so it fails.
     */
    private void discard() {
        if (done && upload == null) {
            return;
        }
        if (!done && failure == null) {
            failure = new ErrorDetails(Kind.INVALID, "Close after abort: " + location);
        }
        done = true;
        buffer = null;
        fill = 0;
        cancel();
    }

    @Override
    public void abort() {
        settled = true;
        discard();
    }

    @Override
    public void close() {
        // A write never committed is abandoned, its upload aborted, so a throw inside try-with-resources publishes
        // nothing; after a commit or an abort there is nothing to do.
        if (!settled) {
            abort();
        }
    }
}
