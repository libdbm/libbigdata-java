package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.net.URI;
import java.time.Duration;
import java.util.function.Supplier;

/**
 * How an {@code S3Storage} reaches its store, in one record. Build
 * options with {@link #builder}. Options out of range are built, and {@link #check} reports them; every operation of
 * an {@code S3Storage} made with them returns that Err before sending anything.
 *
 * @param region      the region requests are signed for
 * @param credentials the keys requests are signed with: fixed {@link Credentials}, or a
 *                    supplier of keys that rotate (an STS session renewed), asked once each time a request is signed, from any
 *                    thread; a supplier that throws, or gives null, fails that request
 * @param endpoint    the store's {@code http} or {@code https} address, or null for AWS's,
 *                    {@code https://s3.<region>.amazonaws.com}; a path ({@code http://host/s3}), which needs path-style
 *                    addressing, starts every request's path and is signed with it
 * @param path        true for path-style addressing ({@code endpoint/bucket/key}), which most S3-compatible stores need;
 *                    false for virtual-hosted ({@code bucket.endpoint/key}), as AWS prefers. A bucket
 *                    whose name holds a dot needs path-style over https on AWS: its virtual host
 *                    ({@code my.bucket.s3.<region>.amazonaws.com}) is not covered by AWS's certificate, so TLS fails
 * @param part        the multipart upload part size in bytes, at least 5 MiB; an object of at most one part is one
 *                    {@code PUT}; a part's whole upload is one request, so its time counts against
 *                    {@code timeout}, and a slow link needs a {@code timeout} long enough to send a part
 * @param retries     how many times a request that is safe to repeat is retried, at least 0; the
 *                    retries of one storage also draw on a shared budget, so a store failing every request is not sent each one
 *                    again
 * @param timeout     how long one request may take, its retries and the upload and download of its body included
 *                    (a part's {@code PUT} sends {@code part} bytes within it), more than zero
 * @param idle        how long one attempt may go without progress, more than zero: no reply's headers, or no byte of its
 *                    body or of the request's, for that long ends the attempt, which is retried on a new connection when it is
 *                    safe to repeat; 30 s by default, so a reply that a store holds back for some seconds, as SeaweedFS holds
 *                    conditional writes racing on one key, is still received
 * @param connections the most requests of one storage in flight at once, at least 1: a request waits for one to
 *                    end, within its {@code timeout}
 */
public record S3Options(String region, Supplier<Credentials> credentials, URI endpoint, boolean path, int part,
        int retries, Duration timeout, Duration idle, int connections) {

    /**
     * The smallest part S3 accepts, but for the last: 5 MiB.
     */
    public static final int SMALLEST = 5 << 20;

    /**
     * The defaults: no region and no credentials, which {@link #check} requires, AWS's endpoint, virtual-hosted
     * addressing, 8 MiB parts, 3 retries and a 60 second timeout; a 30 second idle bound (about the AWS SDK
     * v2's read timeout, so a store that queues a write behind a lock for over 10 s is still answered) and 64
     * connections.
     *
     * @return the default options
     */
    public static S3Options defaults() {
        return builder().build();
    }

    /**
     * A builder starting from the {@link #defaults}.
     *
     * @return the builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Whether the options can be used.
     *
     * @return Ok, or an Err of kind INVALID naming the first component out of range
     */
    public Result<Void, ErrorDetails> check() {
        if (region == null || region.isEmpty()) {
            return Result.fail(Kind.INVALID, "S3Options.region is required");
        }
        if (credentials == null) {
            return Result.fail(Kind.INVALID, "S3Options.credentials is required");
        }
        if (endpoint != null && (endpoint.getHost() == null
                || !"http".equals(endpoint.getScheme()) && !"https".equals(endpoint.getScheme()))) {
            return Result.fail(Kind.INVALID, "S3Options.endpoint must be an http or https address (got " + endpoint
                    + ")");
        }
        if (!path && endpoint != null && endpoint.getRawPath() != null && !endpoint.getRawPath().isEmpty()
                && !"/".equals(endpoint.getRawPath())) {
            return Result.fail(Kind.INVALID, "S3Options.endpoint with a path needs path-style addressing (got "
                    + endpoint + ")");
        }
        if (part < SMALLEST) {
            return Result.fail(Kind.INVALID, "S3Options.part must be at least 5 MiB (got " + part + ")");
        }
        if (retries < 0) {
            return Result.fail(Kind.INVALID, "S3Options.retries must not be negative (got " + retries + ")");
        }
        if (timeout == null || timeout.isNegative() || timeout.isZero()) {
            return Result.fail(Kind.INVALID, "S3Options.timeout must be more than zero (got " + timeout + ")");
        }
        if (idle == null || idle.isNegative() || idle.isZero()) {
            return Result.fail(Kind.INVALID, "S3Options.idle must be more than zero (got " + idle + ")");
        }
        if (connections < 1) {
            return Result.fail(Kind.INVALID, "S3Options.connections must be at least 1 (got " + connections + ")");
        }
        return Result.ok(null);
    }

    /**
     * Builds {@link S3Options}, starting from the defaults.
     */
    public static final class Builder {

        private String region;
        private Supplier<Credentials> credentials;
        private URI endpoint;
        private boolean path;
        private int part = 8 << 20;
        private int retries = 3;
        private Duration timeout = Duration.ofSeconds(60);
        private Duration idle = Duration.ofSeconds(30);
        private int connections = 64;

        private Builder() {
        }

        /**
         * Sets the region.
         *
         * @param value the region requests are signed for
         * @return this builder
         */
        public Builder region(final String value) {
            region = value;
            return this;
        }

        /**
         * Sets the credentials.
         *
         * @param value the keys requests are signed with: {@link Credentials}, or a supplier of keys that rotate
         * @return this builder
         */
        public Builder credentials(final Supplier<Credentials> value) {
            credentials = value;
            return this;
        }

        /**
         * Sets the endpoint.
         *
         * @param value the store's address, or null for AWS's
         * @return this builder
         */
        public Builder endpoint(final URI value) {
            endpoint = value;
            return this;
        }

        /**
         * Sets the addressing.
         *
         * @param value true for path-style, false for virtual-hosted
         * @return this builder
         */
        public Builder path(final boolean value) {
            path = value;
            return this;
        }

        /**
         * Sets the part size.
         *
         * @param value the multipart upload part size in bytes
         * @return this builder
         */
        public Builder part(final int value) {
            part = value;
            return this;
        }

        /**
         * Sets the retries.
         *
         * @param value how many times a safe request is retried
         * @return this builder
         */
        public Builder retries(final int value) {
            retries = value;
            return this;
        }

        /**
         * Sets the timeout.
         *
         * @param value how long one request may take, its retries included
         * @return this builder
         */
        public Builder timeout(final Duration value) {
            timeout = value;
            return this;
        }

        /**
         * Sets the idle bound.
         *
         * @param value how long one attempt may go without progress
         * @return this builder
         */
        public Builder idle(final Duration value) {
            idle = value;
            return this;
        }

        /**
         * Sets the connections.
         *
         * @param value the most requests of one storage in flight at once
         * @return this builder
         */
        public Builder connections(final int value) {
            connections = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public S3Options build() {
            return new S3Options(region, credentials, endpoint, path, part, retries, timeout, idle, connections);
        }
    }
}
