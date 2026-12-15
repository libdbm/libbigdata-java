package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Pending;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Checks;
import com.libdbm.bigdata.storage.internal.Prepares;
import com.libdbm.bigdata.storage.s3.internal.Call;
import com.libdbm.bigdata.storage.s3.internal.Client;
import com.libdbm.bigdata.storage.s3.internal.Errors;
import com.libdbm.bigdata.storage.s3.internal.Escapes;
import com.libdbm.bigdata.storage.s3.internal.HTTPTransport;
import com.libdbm.bigdata.storage.s3.internal.Listing;
import com.libdbm.bigdata.storage.s3.internal.Reply;
import com.libdbm.bigdata.storage.s3.internal.S3Input;
import com.libdbm.bigdata.storage.s3.internal.S3Output;
import com.libdbm.bigdata.storage.s3.internal.Transport;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Amazon S3, or an S3-compatible object store, as a {@link Storage} serving the {@code s3} scheme:
 * {@code s3://bucket/key}, on the JDK alone, signed with AWS Signature Version 4.
 *
 * <ul>
 *   <li>{@link #publish} is a {@code PUT} with {@code If-None-Match: *}, so the store itself refuses a second create
 *       of a key. The store must honour that header; one that ignores it (Garage, for example) lets two writers both
 *       commit, so it is unsafe for Delta and Iceberg tables.</li>
 *   <li>{@link #create} buffers up to a part and sends one {@code PUT}, or a multipart upload for larger objects;
 *       nothing is visible until its commit succeeds.</li>
 *   <li>{@link #open} is one ranged {@code GET} of the object's last 64 KiB, which gives its length and its
 *       {@code ETag} too; every later read asks for that version, so an object replaced while it is open fails with
 *       {@link Kind#CONFLICT} rather than mixing two versions, and reads inside the tail need no request.</li>
 *   <li>Requests that are safe to repeat are retried on throttling and server errors, within a retry budget shared
 *       by the storage; {@link #publish} is retried only when the store says it met a concurrent conditional write
 *       and did not take effect. One deadline, {@link S3Options#timeout}, covers each request and its retries.</li>
 * </ul>
 *
 * <p>Each attempt ends when it makes no progress for {@link S3Options#idle}, and at most
 * {@link S3Options#connections} requests are in flight at once. {@link #close} closes the HTTP client; a closed
 * storage refuses every call. It is safe to use from several threads.
 */
public final class S3Storage implements Storage, AutoCloseable {

    /**
     * How much of an object {@link #open} reads, from its end.
     */
    private static final int TAIL = 64 << 10;

    /**
     * The largest object one {@code CopyObject} copies: 5 GiB.
     */
    private static final long COPIED = 5L << 30;

    private static final Pattern RANGE = Pattern.compile("bytes (\\d+)-(\\d+)/(\\d+)");

    private final Result<Void, ErrorDetails> checked;
    private final Client client;
    private final int part;
    private final Transport transport;
    private final AtomicBoolean closed = new AtomicBoolean();

    /**
     * A storage reaching its store with {@code options}. Options that {@link S3Options#check} refuses are not thrown:
     * every operation returns that Err.
     *
     * @param options the region, credentials, endpoint and the rest
     */
    public S3Storage(final S3Options options) {
        this(options, new HTTPTransport(options.idle()));
    }

    /**
     * A storage sending its requests through {@code transport}, for tests.
     *
     * @param options   the region, credentials, endpoint and the rest
     * @param transport what sends the requests
     */
    S3Storage(final S3Options options, final Transport transport) {
        this.checked = options.check();
        this.client = checked.ok() ? new Client(options, transport) : null;
        this.part = options.part();
        this.transport = transport;
    }

    /**
     * A {@code HEAD} 200's {@code Content-Length}: IO when it has none it can be read by.
     */
    private static Result<Long, ErrorDetails> length(final String operation, final Location location,
            final Reply reply) {
        final var header = reply.header("content-length");
        try {
            final var length = header == null ? -1 : Long.parseLong(header.trim());
            if (length >= 0) {
                return Result.ok(length);
            }
        } catch (final NumberFormatException ignored) {
            // reported below
        }
        return Result.fail(Kind.IO, "S3 " + operation + " of " + location + " returned no readable Content-Length ("
                + header + ")");
    }

    /**
     * An object's version tag, its {@code ETag}; empty when the reply has none.
     */
    private static String tag(final String etag) {
        return etag == null ? "" : etag;
    }

    @Override
    public String scheme() {
        return "s3";
    }

    /**
     * The failure every operation on {@code location} returns before sending, or null.
     */
    private <T> Result<T, ErrorDetails> refuse(final Location location) {
        if (closed.get()) {
            return Result.fail(Kind.INVALID, "Use after close: " + location);
        }
        if (!checked.ok()) {
            return checked.cast();
        }
        final Result<T, ErrorDetails> other = Checks.scheme(this, location);
        if (other != null) {
            return other;
        }
        // Before an output exists, so a write to an invalid bucket fails here rather than at its commit.
        final var bucket = client.bucket(location.authority());
        return bucket.ok() ? null : bucket.cast();
    }

    /**
     * Closes the storage's HTTP client, waiting for the requests in flight to end, each within its deadline; every
     * later call is an Err of kind INVALID {@code Use after close: <location>}, as a write after an output's close
     * is. Closing again does nothing.
     */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            transport.close();
        }
    }

    @Override
    public Result<Input, ErrorDetails> open(final Location location) {
        final Result<Input, ErrorDetails> refused = refuse(location);
        if (refused != null) {
            return refused;
        }
        final var sent = client.send(Call.of("open", "GET", location).headers(Map.of("range", "bytes=-" + TAIL))
                .limit(TAIL).idempotent());
        if (!(sent instanceof Ok<Reply, ErrorDetails>(var reply))) {
            return sent.cast();
        }
        return switch (reply.status()) {
            case 206 -> tail(location, reply);
            // Some stores refuse a suffix range of an empty object.
            case 416 -> head(location);
            case 200 -> whole(location, reply);
            default -> Result.err(Errors.failure("open", location, reply.status(), reply.text()));
        };
    }

    /**
     * The handle a 200 to the open gives: a server may answer a range with the whole object (RFC 9110), which is
     * then at most the tail, as the reply's limit holds it. Its body is the object only when it is empty or its
     * {@code Content-Length} says it is whole.
     */
    private Result<Input, ErrorDetails> whole(final Location location, final Reply reply) {
        final var size = reply.body().length;
        if (size > 0 && !Integer.toString(size).equals(reply.header("content-length"))) {
            return Result.fail(Kind.IO, "Ranged read of " + location + " returned " + size + " bytes with status 200"
                    + " and no Content-Length naming them, not its last " + TAIL + " at most (the server ignored the"
                    + " Range header)");
        }
        return Result.ok(new S3Input(client, location, size, reply.header("etag"), reply.body()));
    }

    /**
     * The handle a ranged open's 206 gives: the length from its {@code Content-Range}, the tail its body.
     */
    private Result<Input, ErrorDetails> tail(final Location location, final Reply reply) {
        final var header = reply.header("content-range");
        final var match = header == null ? null : RANGE.matcher(header);
        if (match == null || !match.matches()) {
            return Result.fail(Kind.IO, "S3 open of " + location + " returned no readable Content-Range ("
                    + header + ")");
        }
        final long from;
        final long to;
        final long length;
        try {
            from = Long.parseLong(match.group(1));
            to = Long.parseLong(match.group(2));
            length = Long.parseLong(match.group(3));
        } catch (final NumberFormatException error) {
            return Result.fail(Kind.IO, "S3 open of " + location + " returned no readable Content-Range ("
                    + header + ")");
        }
        if (to != length - 1 || from > to || to - from + 1 != reply.body().length) {
            return Result.fail(Kind.IO, "Ranged read of " + location + " returned " + reply.body().length
                    + " bytes with status 206 for the range " + header + " (the server cut short the Range header)");
        }
        return Result.ok(new S3Input(client, location, length, reply.header("etag"), reply.body()));
    }

    /**
     * The handle a {@code HEAD} gives, with no tail.
     */
    private Result<Input, ErrorDetails> head(final Location location) {
        final var sent = client.send(Call.of("open", "HEAD", location).idempotent());
        if (!(sent instanceof Ok<Reply, ErrorDetails>(var reply))) {
            return sent.cast();
        }
        if (reply.status() != 200) {
            return Result.err(explain("open", location, reply.status()));
        }
        final var length = length("open", location, reply);
        if (!(length instanceof Ok<Long, ErrorDetails>(var size))) {
            return length.cast();
        }
        return Result.ok(new S3Input(client, location, size, reply.header("etag"), new byte[0]));
    }

    /**
     * The failure of a {@code HEAD} for {@code operation} that returned {@code status}. A {@code HEAD}'s reply has no
     * body, so for a 400 or 403 the S3 code (a skewed clock, an expired token) is asked for by a one-byte {@code GET},
     * whose error reply carries it; otherwise, or when that tells nothing more, the {@code HEAD}'s status alone.
     */
    private ErrorDetails explain(final String operation, final Location location, final int status) {
        if (status != 400 && status != 403) {
            return Errors.failure(operation, location, status, "");
        }
        final var sent = client.send(Call.of(operation, "GET", location).headers(Map.of("range", "bytes=0-0")).limit(1)
                .idempotent());
        if (sent instanceof Ok<Reply, ErrorDetails>(var reply) && reply.status() >= 300
                && Errors.details(reply.text()).code() != null) {
            return Errors.failure(operation, location, reply.status(), reply.text());
        }
        return Errors.failure(operation, location, status, "");
    }

    @Override
    public Result<Output, ErrorDetails> create(final Location location) {
        final Result<Output, ErrorDetails> refused = refuse(location);
        if (refused != null) {
            return refused;
        }
        return Result.ok(new S3Output(client, location, part));
    }

    @Override
    public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
        final Result<Void, ErrorDetails> refused = refuse(location);
        if (refused != null) {
            return refused;
        }
        final var sent = client.send(Call.of("publish", "PUT", location).headers(Map.of("if-none-match", "*"))
                .body(bytes, 0, bytes.length));
        if (!(sent instanceof Ok<Reply, ErrorDetails>(var reply))) {
            return sent.cast();
        }
        if (reply.status() == 200) {
            return Result.ok(null);
        }
        if (reply.status() >= 500) {
            return Result.fail(Kind.INDETERMINATE, "S3 publish of " + location + " returned status " + reply.status()
                    + ": it may or may not have been written");
        }
        // The client retried a concurrent conditional write while its deadline allowed; another may yet land.
        if (Errors.conflicted(reply.status(), Errors.details(reply.text()).code())) {
            return Result.fail(Kind.INDETERMINATE, "S3 publish of " + location + " met a concurrent conditional write"
                    + " (ConditionalRequestConflict) on every attempt: whether it exists now is unknown");
        }
        final var failure = Errors.failure("publish", location, reply.status(), reply.text());
        if (failure.kind() == Kind.CONFLICT) {
            return Result.fail(Kind.CONFLICT, "Already exists: " + location);
        }
        return Result.err(failure);
    }

    /**
     * {@inheritDoc}
     *
     * <p>A replacing commit is one {@code CopyObject} of the staged object, which lands whole however often it is
     * sent; an object over 5 GiB, the most one copy takes, is streamed through {@link #create}. An exclusive commit
     * is a {@link #publish}.
     */
    @Override
    public Result<Pending, ErrorDetails> prepare(final Location location, final String id, final boolean exclusive) {
        return Prepares.prepare(this, location, id, exclusive, mover(COPIED));
    }

    @Override
    public Result<Prepared, ErrorDetails> resume(final Map<String, Object> token) {
        return Prepares.resume(this, token, mover(COPIED));
    }

    /**
     * The mover of this storage, copying an object of up to {@code most} bytes on the server.
     */
    Prepares.Mover mover(final long most) {
        final var copier = Prepares.copier(this);
        return new Prepares.Mover() {
            @Override
            public Result<Void, ErrorDetails> replace(final Location staged, final Location target) {
                final var entry = stat(staged);
                if (!entry.ok()) {
                    return entry.cast();
                }
                if (entry.value().isEmpty()) {
                    return Result.fail(Kind.MISSING, "No staged object at " + staged);
                }
                if (entry.value().get().size() > most) {
                    return copier.replace(staged, target);
                }
                return copy(staged, target);
            }

            @Override
            public Result<Void, ErrorDetails> create(final Location staged, final Location target,
                    final byte[] bytes) {
                return publish(target, bytes);
            }
        };
    }

    /**
     * A {@code CopyObject} of {@code staged} to {@code target}: a copy of one source is the same object however often
     * it lands, so it is sent again on a retryable failure.
     */
    private Result<Void, ErrorDetails> copy(final Location staged, final Location target) {
        final Result<Void, ErrorDetails> refused = refuse(target);
        if (refused != null) {
            return refused;
        }
        final var source = "/" + staged.authority() + "/" + Escapes.path(staged.path());
        final var sent = client.send(Call.of("copy", "PUT", target).headers(Map.of("x-amz-copy-source", source))
                .idempotent());
        if (!(sent instanceof Ok<Reply, ErrorDetails>(var reply))) {
            return Result.fail(Kind.INDETERMINATE, "S3 copy of " + staged + " to " + target
                    + " may or may not have taken effect: " + sent.error().message(), sent.error().cause());
        }
        // A copy can fail with status 200 and an error in its body.
        if (reply.status() == 200 && Errors.details(reply.text()).code() == null) {
            return Result.ok(null);
        }
        if (reply.status() >= 500) {
            return Result.fail(Kind.INDETERMINATE, "S3 copy of " + staged + " to " + target + " returned status "
                    + reply.status() + ": it may or may not have taken effect");
        }
        return Result.err(Errors.failure("copy", target, reply.status(), reply.text()));
    }

    @Override
    public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
        final Result<Entry, ErrorDetails> refused = refuse(prefix);
        if (refused != null) {
            return Stream.of(refused);
        }
        return Listing.of(client, prefix, recursive);
    }

    @Override
    public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
        final Result<Optional<Entry>, ErrorDetails> refused = refuse(location);
        if (refused != null) {
            return refused;
        }
        final var sent = client.send(Call.of("stat", "HEAD", location).idempotent());
        if (!(sent instanceof Ok<Reply, ErrorDetails>(var reply))) {
            return sent.cast();
        }
        if (reply.status() == 404) {
            return Result.ok(Optional.empty());
        }
        if (reply.status() != 200) {
            return Result.err(explain("stat", location, reply.status()));
        }
        return length("stat", location, reply).then(size -> reply.date("last-modified")
                .<Result<Optional<Entry>, ErrorDetails>>map(modified -> Result.ok(Optional.of(Entry.object(location,
                        size, modified, tag(reply.header("etag"))))))
                .orElseGet(() -> Result.fail(Kind.IO, "S3 stat of " + location
                        + " returned no readable Last-Modified")));
    }

    @Override
    public Result<Void, ErrorDetails> delete(final Location location) {
        final Result<Void, ErrorDetails> refused = refuse(location);
        if (refused != null) {
            return refused;
        }
        final var sent = client.send(Call.of("delete", "DELETE", location).idempotent());
        if (!(sent instanceof Ok<Reply, ErrorDetails>(var reply))) {
            return sent.cast();
        }
        return switch (reply.status()) {
            case 200, 204, 404 -> Result.ok(null);
            default -> Result.err(Errors.failure("delete", location, reply.status(), reply.text()));
        };
    }

    @Override
    public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
        final Result<Location, ErrorDetails> refused = refuse(location);
        if (refused != null) {
            return refused;
        }
        if (root.contains(location)) {
            return Result.ok(location);
        }
        return Result.fail(Kind.DENIED, "Access denied: " + location + " is outside " + root);
    }
}
