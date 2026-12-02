package org.libdbm.bigdata.cli.internal;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;

/**
 * The CLI's output stream: it keeps the first write failure, which a {@code PrintStream} above it would only flag, and
 * refuses every write after it, so the run can stop and exit with the failure's code.
 */
public final class Sink extends OutputStream {

    /**
     * The exit code of a run whose output was a pipe closed by its reader: 128 + SIGPIPE, as a shell reports it.
     */
    public static final int PIPE = 141;

    private final OutputStream target;
    private final boolean pipe;
    private IOException failure;

    /**
     * A sink over {@code target}.
     *
     * @param target where the bytes go
     * @param pipe   whether {@code target} is a pipe or a socket, whose only failed write is its reader gone
     */
    public Sink(final OutputStream target, final boolean pipe) {
        this.target = Objects.requireNonNull(target, "target");
        this.pipe = pipe;
    }

    /**
     * The first write failure, or null.
     *
     * @return the failure, or null when every write succeeded
     */
    public IOException failure() {
        return failure;
    }

    /**
     * Whether the first failure was a broken pipe (EPIPE): the reader closed it, as {@code head} does. The JVM ignores
     * SIGPIPE, and the write's exception carries only the C library's text, which a locale may translate (glibc's
     * German is {@code Datenübergabe unterbrochen (broken pipe)}), so a failure is a broken pipe when the output is a
     * pipe or a socket, where a write fails for no other reason.
     *
     * @return whether the output's reader went away
     */
    public boolean broken() {
        return failure != null && pipe;
    }

    @Override
    public void write(final int value) throws IOException {
        write(new byte[]{(byte) value}, 0, 1);
    }

    @Override
    public void write(final byte[] bytes, final int offset, final int length) throws IOException {
        if (failure != null) {
            throw failure;
        }
        try {
            target.write(bytes, offset, length);
        } catch (final IOException error) {
            failure = error;
            throw error;
        }
    }

    @Override
    public void flush() throws IOException {
        if (failure != null) {
            throw failure;
        }
        try {
            target.flush();
        } catch (final IOException error) {
            failure = error;
            throw error;
        }
    }
}
