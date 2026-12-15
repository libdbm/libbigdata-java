package com.libdbm.bigdata.storage.s3.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Backoff;
import com.libdbm.bigdata.core.internal.Durations;
import com.libdbm.bigdata.storage.internal.References;
import com.libdbm.bigdata.storage.s3.Credentials;
import com.libdbm.bigdata.storage.s3.S3Options;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

/**
 * Signs, addresses and sends the requests of one {@code S3Storage}, retrying those safe to repeat. Its retries draw
 * on one {@link Budget}.
 */
public final class Client {

    /**
     * The longest {@code Retry-After} honoured, in seconds: a day, past any request's deadline.
     */
    private static final long DAY = 86_400;
    /**
     * How far a request's signing time may be from the store's clock: S3's 15 minutes.
     */
    private static final Duration SKEW = Duration.ofMinutes(15);
    /**
     * The first backoff window of a retry, in milliseconds: 50 ms.
     */
    private static final int BASE = 50;
    /**
     * The widest backoff window of a retry, in milliseconds: 2 s.
     */
    private static final int CAP = 2000;
    /**
     * The first backoff window of a throttled retry, in milliseconds, as in the AWS SDKs' standard mode.
     */
    private static final int SLOW = 500;
    /**
     * The widest backoff window of a throttled retry, in milliseconds.
     */
    private static final int CEILING = 20_000;
    private final URI endpoint;
    /**
     * The endpoint's path, unencoded and without a trailing {@code /}, that starts every request's path; or empty.
     */
    private final String base;
    private final boolean path;
    private final int retries;
    private final Duration timeout;
    private final Supplier<Credentials> credentials;
    private final String region;
    private final Transport transport;
    private final Budget budget = new Budget();
    private final Semaphore connections;
    /**
     * How far this clock lags the store's, in milliseconds, as a skewed request's reply showed; added to signings.
     */
    private volatile long offset;

    /**
     * A client for checked {@code options}.
     *
     * @param options   the storage's options, which {@link S3Options#check} accepts
     * @param transport what sends the requests
     */
    public Client(final S3Options options, final Transport transport) {
        this.endpoint = options.endpoint() != null ? options.endpoint()
                : URI.create("https://s3." + options.region() + ".amazonaws.com");
        final var prefix = endpoint.getPath() == null ? "" : endpoint.getPath();
        this.base = prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix;
        this.path = options.path();
        this.retries = options.retries();
        this.timeout = options.timeout();
        this.credentials = options.credentials();
        this.region = options.region();
        this.transport = transport;
        this.connections = new Semaphore(options.connections(), true);
    }

    /**
     * Whether {@code sent} is an interrupted attempt: the thread is interrupted (a stream closed early cancels its
     * reads so), or the transport reports an interrupt. It is never retried and takes nothing from the budget.
     */
    private static boolean interrupted(final Result<Reply, ErrorDetails> sent) {
        return Thread.currentThread().isInterrupted()
                || sent instanceof Err<Reply, ErrorDetails>(var error) && error.cause() instanceof InterruptedException;
    }

    /**
     * The full-jitter backoff before retry {@code attempt}: up to 50 ms doubling to 2 s, or for a throttled reply up
     * to 500 ms doubling to 20 s, as in the AWS SDKs' standard mode.
     *
     * @param attempt   the attempts before this retry, less one
     * @param throttled whether the reply was a throttling one ({@link Errors#throttled})
     * @param random    the source of the jitter
     * @return a pause in (0, window], the window the base doubled {@code attempt} times, at most the cap
     */
    public static Duration backoff(final int attempt, final boolean throttled, final RandomGenerator random) {
        return throttled ? Backoff.delay(attempt, random, SLOW, CEILING) : Backoff.delay(attempt, random, BASE, CAP);
    }

    /**
     * The pause before retry {@code attempt}: the backoff, or the reply's {@code Retry-After} seconds when longer,
     * at most a day, past any request's deadline, so a huge one cannot overflow.
     */
    private static Duration pause(final int attempt, final Result<Reply, ErrorDetails> sent,
            final boolean throttled) {
        final var backoff = backoff(attempt, throttled, ThreadLocalRandom.current());
        final var header = sent instanceof Ok<Reply, ErrorDetails>(var reply) ? reply.header("retry-after") : null;
        try {
            final var after = header == null ? 0 : Long.parseLong(header.trim());
            return after > backoff.toSeconds() ? Duration.ofSeconds(Math.min(after, DAY)) : backoff;
        } catch (final NumberFormatException unreadable) {
            // An HTTP date, or no number: the backoff alone.
            return backoff;
        }
    }

    /**
     * Whether {@code bucket} is a bucket name: 1 to 255 letters, digits, dots, hyphens and underscores, not only dots
     * (which as a path-style bucket would climb out of the endpoint's prefix).
     */
    private static boolean named(final String bucket) {
        if (bucket.isEmpty() || bucket.length() > 255 || References.dots(bucket)) {
            return false;
        }
        for (var i = 0; i < bucket.length(); i++) {
            final var c = bucket.charAt(i);
            if (!(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-'
                    || c == '_')) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code sent}, a transport failure made the call's.
     */
    private static Result<Reply, ErrorDetails> failed(final Call call, final Result<Reply, ErrorDetails> sent) {
        return switch (sent) {
            case Ok<Reply, ErrorDetails> ok -> ok;
            case Err<Reply, ErrorDetails>(var error) -> Result.err(failure(call, error));
        };
    }

    /**
     * The failure for a transport {@code error}: no reply, a broken one, or one past its limit, which for a ranged
     * read is a server ignoring {@code Range}.
     */
    private static ErrorDetails failure(final Call call, final ErrorDetails error) {
        if (error.kind() == Kind.LIMIT && call.headers().containsKey("range")) {
            return new ErrorDetails(Kind.IO, "Ranged read of " + call.location() + " returned more than the "
                    + call.limit() + " bytes requested (the server ignored or cut short the Range header)");
        }
        final var reason = error.kind() == Kind.TIMEOUT ? "timed out" : error.message();
        return call.safe()
                ? new ErrorDetails(Kind.IO, "S3 " + call.operation() + " of " + call.location() + " failed: " + reason,
                        error.cause())
                : new ErrorDetails(Kind.INDETERMINATE, "S3 " + call.operation() + " of " + call.location()
                        + " may or may not have taken effect: " + reason, error.cause());
    }

    /**
     * The URL host for {@code bucket}, with the endpoint's port when it is not the scheme's default.
     *
     * @param bucket the bucket
     * @return {@code bucket.host} when virtual-hosted, the endpoint's host when path-style
     */
    private String host(final String bucket) {
        final var port = endpoint.getPort();
        final var standard = port == -1 || "https".equals(endpoint.getScheme()) && port == 443
                || "http".equals(endpoint.getScheme()) && port == 80;
        final var host = path ? endpoint.getHost() : bucket + "." + endpoint.getHost();
        return standard ? host : host + ":" + port;
    }

    /**
     * Whether {@code bucket} can be sent to. An authority with a query, fragment, user information or port would move
     * the request's host off the store's: only a bucket name, at the host built for it, is signed and sent.
     *
     * @param bucket the location's authority
     * @return Ok, or an Err of kind INVALID ({@code Invalid S3 bucket name "<bucket>"}) for one that is not a bucket
     * name, or that cannot be addressed as one in this client's style
     */
    public Result<Void, ErrorDetails> bucket(final String bucket) {
        if (!named(bucket)) {
            return Result.fail(Kind.INVALID, "Invalid S3 bucket name \"" + bucket + "\"");
        }
        final var expected = path ? endpoint.getHost() : bucket + "." + endpoint.getHost();
        if (!expected.equalsIgnoreCase(URI.create(endpoint.getScheme() + "://" + host(bucket) + "/").getHost())) {
            return Result.fail(Kind.INVALID, "S3 bucket \"" + bucket + "\" cannot be addressed as " + expected
                    + " (use path-style addressing)");
        }
        return Result.ok(null);
    }

    /**
     * Sends {@code call} and reads its reply, up to its limit. A safe request is retried up to the options'
     * {@code retries} times while its reply is an error worth retrying ({@link Errors#retry}, or a 429) or no reply
     * comes, after a full-jitter pause ({@link #backoff}), or the reply's {@code Retry-After} when longer; each attempt
     * is signed afresh, with the credentials the options supply then. One deadline, the options' {@code timeout},
     * covers every attempt and pause: each attempt is given what is left of it, and no retry starts that would pass
     * it, the wait for one of the options' {@code connections} included. Every retry draws on the client's budget.
     * A reply whose body passes the call's limit is not retried, nor is an interrupted attempt, which is returned at
     * once. An unsafe request is retried only while its reply says it
     * did not take effect: it met a concurrent conditional write ({@link Errors#conflicted}), or the store asked it to
     * slow down ({@code SlowDown}), which leaves it safe to send again. A request refused as signed too far from the
     * store's clock ({@link #skewed}) is signed again once, at once, with the offset the reply's {@code Date} gives,
     * which the client keeps for every signing after; safe or not, the store did nothing.
     *
     * @param call the request
     * @return the last reply, whatever its status; or an Err of kind IO when no reply came or it passed its limit,
     * INDETERMINATE for an unsafe request, DENIED or IO when the credentials could not be had, or INVALID,
     * nothing sent, when the location's bucket is not a bucket name or cannot be addressed as one
     */
    public Result<Reply, ErrorDetails> send(final Call call) {
        final var bucket = bucket(call.location().authority());
        if (!bucket.ok()) {
            return bucket.cast();
        }
        final var deadline = System.nanoTime() + Durations.nanos(timeout);
        var corrected = false;
        for (var attempt = 0;; attempt++) {
            final var keys = keys(call);
            if (!(keys instanceof Ok<Credentials, ErrorDetails>(var credential))) {
                return keys.cast();
            }
            final var sent = once(call, credential, Duration.ofNanos(deadline - System.nanoTime()));
            if (interrupted(sent)) {
                return failed(call, sent);
            }
            // Only an error reply, or a completion (a POST, which can fail with status 200), carries an error code;
            // a read's body is never decoded.
            final var code = sent instanceof Ok<Reply, ErrorDetails>(var reply)
                    && (reply.status() >= 300 || "POST".equals(call.method())) ? Errors.details(reply.text()).code()
                            : null;
            if (!corrected && sent instanceof Ok<Reply, ErrorDetails>(var reply) && skewed(reply, code)) {
                corrected = true;
                offset = Duration.between(Instant.now(), reply.date("date").orElseThrow()).toMillis();
                // Not a retry: it takes neither an attempt nor a token.
                attempt--;
                continue;
            }
            final var throttled = sent instanceof Ok<Reply, ErrorDetails>(var reply)
                    && Errors.throttled(reply.status(), code);
            final var retry = switch (sent) {
                case Ok<Reply, ErrorDetails>(var reply) when !call.safe() -> Errors.conflicted(reply.status(), code)
                        || "SlowDown".equals(code);
                case Ok<Reply, ErrorDetails>(var reply) -> throttled || Errors.retry(reply.status(), code)
                        && (reply.status() >= 300 || "POST".equals(call.method()));
                case Err<Reply, ErrorDetails>(var error) -> call.safe() && (error.kind() == Kind.IO
                        || error.kind() == Kind.TIMEOUT);
            };
            if (!retry) {
                budget.refund();
                return failed(call, sent);
            }
            if (attempt >= retries) {
                return failed(call, sent);
            }
            final var pause = pause(attempt, sent, throttled);
            final var cost = throttled ? Budget.THROTTLED
                    : sent instanceof Err<Reply, ErrorDetails>(var error) && error.kind() == Kind.TIMEOUT
                            ? Budget.TIMEOUT : Budget.COST;
            // By difference, so a wrap of nanoTime cannot flip it.
            if (pause.toNanos() >= deadline - System.nanoTime() || !budget.take(cost)) {
                return failed(call, sent);
            }
            try {
                Thread.sleep(pause);
            } catch (final InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return failed(call, sent);
            }
        }
    }

    /**
     * Whether {@code reply}, of error {@code code}, refuses a request as signed too far from the store's clock: a 403
     * with a readable {@code Date}, whose code is {@code RequestTimeTooSkewed}, or which has no code (a {@code HEAD}'s
     * reply has no body) and whose date is more than {@link #SKEW} from this clock with the offset known so far.
     */
    private boolean skewed(final Reply reply, final String code) {
        final var date = reply.date("date");
        if (reply.status() != 403 || date.isEmpty()) {
            return false;
        }
        return "RequestTimeTooSkewed".equals(code) || code == null && Duration.between(
                Instant.now().plusMillis(offset), date.get()).abs().compareTo(SKEW) > 0;
    }

    /**
     * The credentials the options supply now, for signing {@code call}.
     */
    private Result<Credentials, ErrorDetails> keys(final Call call) {
        final Credentials keys;
        try {
            keys = credentials.get();
        } catch (final RuntimeException error) {
            // Neither the exception's message nor the exception is kept: it may hold what the supplier read, and a
            // cause is printed with its message wherever the failure is logged.
            return Result.fail(Kind.IO, "S3 " + call.operation() + " of " + call.location()
                    + " failed: the credentials supplier threw " + error.getClass().getSimpleName());
        }
        return keys != null ? Result.ok(keys) : Result.fail(Kind.DENIED, "S3 " + call.operation() + " of "
                + call.location() + " failed: the credentials supplier gave none");
    }

    /**
     * Sends one request, signed with {@code keys}, once one of the requests in flight has ended when there are as
     * many as the options' {@code connections}, and reads its reply up to its limit within {@code left}, the wait
     * included; a transport failure as the transport gave it.
     */
    private Result<Reply, ErrorDetails> once(final Call call, final Credentials keys, final Duration left) {
        final var deadline = System.nanoTime() + Durations.nanos(left);
        try {
            if (!connections.tryAcquire(Durations.nanos(left), TimeUnit.NANOSECONDS)) {
                return Result.fail(Kind.TIMEOUT, "timed out");
            }
        } catch (final InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Result.fail(Kind.IO, "interrupted", interrupted);
        }
        try {
            return attempt(call, keys, Duration.ofNanos(deadline - System.nanoTime()));
        } finally {
            connections.release();
        }
    }

    /**
     * Signs, addresses and sends one request within {@code left}.
     */
    private Result<Reply, ErrorDetails> attempt(final Call call, final Credentials keys, final Duration left) {
        if (left.isNegative() || left.isZero()) {
            return Result.fail(Kind.TIMEOUT, "timed out");
        }
        final var bucket = call.location().authority();
        final var route = path ? base + "/" + bucket + (call.key().isEmpty() ? "" : "/" + call.key())
                : "/" + call.key();
        final var host = host(bucket);
        final var headers = new HashMap<String, String>(call.headers());
        headers.put("host", host);
        // TLS protects the payload over https, so it is not hashed there.
        final var hash = "https".equals(endpoint.getScheme()) ? Signer.UNSIGNED
                : Signer.hash(call.body(), call.offset(), call.count());
        final var signed = new Signer(keys, region).sign(call.method(), route, call.query(), headers, hash,
                Instant.now().plusMillis(offset));
        signed.remove("host");
        final var text = call.query().isEmpty() ? "" : "?" + Escapes.query(call.query());
        final var uri = URI.create(endpoint.getScheme() + "://" + host + Escapes.path(route) + text);
        final var request = new Request(call.method(), uri, signed, call.body(), call.offset(), call.count(),
                call.limit());
        return transport.send(request, left);
    }

    /**
     * The retries of one client, a token bucket with the AWS SDKs' numbers: a
     * retry takes {@link #COST} tokens of {@link #SIZE}, one after a timeout {@link #TIMEOUT}, one after a throttled
     * reply {@link #THROTTLED}, and a request that ends without one more retry returns one. While it holds too few,
     * requests are tried once, so a store that fails every request is not sent each one {@code retries} more times;
     * as requests succeed again, it fills.
     */
    private static final class Budget {

        /**
         * The tokens a full budget holds.
         */
        static final int SIZE = 500;

        /**
         * The tokens a retry takes.
         */
        static final int COST = 5;

        /**
         * The tokens a retry after a timeout takes.
         */
        static final int TIMEOUT = 10;

        /**
         * The tokens a retry after a throttled reply takes.
         */
        static final int THROTTLED = 1;

        private int tokens = SIZE;

        /**
         * Takes {@code cost} tokens, or none when too few are left: whether the retry may be sent.
         */
        synchronized boolean take(final int cost) {
            if (tokens < cost) {
                return false;
            }
            tokens -= cost;
            return true;
        }

        /**
         * Returns a token, up to a full budget.
         */
        synchronized void refund() {
            tokens = Math.min(SIZE, tokens + 1);
        }
    }
}
