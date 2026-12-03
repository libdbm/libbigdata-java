package com.libdbm.bigdata.storage.s3.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.internal.Checks;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * A read handle on one version of an S3 object. Every ranged read asks for the version seen at
 * open by {@code If-Match}, so an object replaced while it is open is CONFLICT rather than two versions mixed. The
 * object's tail, which the open read, is held, and reads inside it are served with no request.
 */
public final class S3Input implements Input {

    /**
     * The bytes each ranged read of {@link #stream} asks for.
     */
    private static final int CHUNK = 1 << 20;

    /**
     * The ranged reads {@link #stream} keeps in flight.
     */
    private static final int AHEAD = 4;

    /**
     * Runs the reads a stream keeps in flight.
     */
    private static final ExecutorService READS = Executors.newVirtualThreadPerTaskExecutor();

    private final Client client;
    private final Location location;
    private final long length;
    private final String tag;
    private final byte[] tail;
    private final long start;

    /**
     * A handle on the object at {@code location}.
     *
     * @param client   what sends the reads
     * @param location the object
     * @param length   its size
     * @param tag      the version read, its {@code ETag}; null for none, when reads are not pinned
     * @param tail     the object's last bytes, read at open; empty for none
     */
    public S3Input(final Client client, final Location location, final long length, final String tag,
            final byte[] tail) {
        this.client = client;
        this.location = location;
        this.length = length;
        this.tag = tag;
        this.tail = tail;
        this.start = length - tail.length;
    }

    @Override
    public long length() {
        return length;
    }

    @Override
    public Result<byte[], ErrorDetails> read(final long offset, final int count) {
        final Result<byte[], ErrorDetails> outside = Checks.range(offset, count, length);
        if (outside != null) {
            return outside;
        }
        final var end = Math.min(offset + count, length);
        if (end == offset) {
            return Result.ok(new byte[0]);
        }
        if (offset >= start) {
            return Result.ok(Arrays.copyOfRange(tail, (int) (offset - start), (int) (end - start)));
        }
        // Only the bytes before the tail are asked for; the rest is joined from it.
        final var upper = Math.min(end, start);
        final var headers = new HashMap<String, String>();
        headers.put("range", "bytes=" + offset + "-" + (upper - 1));
        if (tag != null) {
            headers.put("if-match", tag);
        }
        final var sent = client.send(Call.of("read", "GET", location).headers(headers).limit((int) (upper - offset))
                .idempotent());
        if (!(sent instanceof Ok<Reply, ErrorDetails>(var reply))) {
            return sent.cast();
        }
        final var body = body(reply, (int) (upper - offset));
        if (!(body instanceof Ok<byte[], ErrorDetails>(var bytes)) || end <= start) {
            return body;
        }
        final var out = Arrays.copyOf(bytes, (int) (end - offset));
        System.arraycopy(tail, 0, out, bytes.length, (int) (end - start));
        return Result.ok(out);
    }

    /**
     * A ranged GET's body: a 206 of exactly {@code expected} bytes. A server or proxy that ignores {@code Range}
     * answers 200 with the whole object, and a short 206 loses bytes; accepting either repeats or drops content
     * silently.
     */
    private Result<byte[], ErrorDetails> body(final Reply reply, final int expected) {
        if (reply.status() == 206 && reply.body().length == expected) {
            return Result.ok(reply.body());
        }
        return switch (reply.status()) {
            case 206, 200 -> Result.fail(Kind.IO, "Ranged read of " + location + " returned " + reply.body().length
                    + " bytes with status " + reply.status() + ", not the " + expected
                    + " requested (the server ignored or cut short the Range header)");
            case 412 -> Result.fail(Kind.CONFLICT, location + " was replaced while it was open");
            default -> Result.err(Errors.failure("read", location, reply.status(), reply.text()));
        };
    }

    /**
     * The bytes from {@code offset}, in chunks read {@link #AHEAD} at a time and given in order: a run of serial
     * reads waits a round trip for each chunk. A negative {@code offset} is one INVALID Err; one past the end gives
     * nothing.
     */
    @Override
    public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
        if (offset < 0) {
            return Stream.of(read(offset, (int) Math.min(CHUNK, length - offset)));
        }
        final var chunks = new Chunks(offset);
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(chunks, Spliterator.ORDERED), false)
                .onClose(chunks::cancel);
    }

    @Override
    public void close() {
    }

    /**
     * The chunks of a stream, with up to {@link #AHEAD} reads in flight; closing the stream interrupts them, which
     * ends their exchanges.
     */
    private final class Chunks implements Iterator<Result<byte[], ErrorDetails>> {

        private final ArrayDeque<Future<Result<byte[], ErrorDetails>>> pending = new ArrayDeque<>();
        private long next;
        private boolean failed;

        Chunks(final long offset) {
            this.next = offset;
        }

        private static Result<byte[], ErrorDetails> await(final Future<Result<byte[], ErrorDetails>> future) {
            try {
                return future.get();
            } catch (final InterruptedException error) {
                future.cancel(true);
                Thread.currentThread().interrupt();
                return Result.fail(Kind.IO, "interrupted", error);
            } catch (final ExecutionException | CancellationException error) {
                throw new IllegalStateException("A ranged read failed", error);
            }
        }

        private void fill() {
            while (!failed && pending.size() < AHEAD && next < length) {
                final var from = next;
                final var size = (int) Math.min(CHUNK, length - from);
                next = from + size;
                pending.add(READS.submit(() -> read(from, size)));
            }
        }

        @Override
        public boolean hasNext() {
            fill();
            return !pending.isEmpty();
        }

        @Override
        public Result<byte[], ErrorDetails> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            final var chunk = await(pending.removeFirst());
            if (chunk instanceof Err) {
                failed = true;
                cancel();
            }
            return chunk;
        }

        void cancel() {
            pending.forEach(future -> future.cancel(true));
            pending.clear();
        }
    }
}
