package com.libdbm.bigdata.storage.internal;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;

/**
 * The open file channels of one {@code LocalStorage}, at most {@code cap} of them when it has a cap. A read leases
 * its file's channel, opening it again when it was closed; a leased channel is never closed, so the cap may be passed
 * by the reads in flight. Once more channels are open than the cap, the idle ones are closed, least recently used
 * first. A channel is reopened only on the file it first opened: a file renamed over is {@link Changed}, and a
 * deleted one fails as the open does ({@code NoSuchFileException}). A file that is not a regular file (a named pipe)
 * cannot be opened again where it left off, so its channel is kept open until its handle closes.
 */
public final class Handles {

    private final int cap;

    private final Opener opener;

    /**
     * The open channels no read holds, least recently used first.
     */
    private final LinkedHashSet<Handle> idle = new LinkedHashSet<>();

    private int open;

    /**
     * A pool of channels.
     *
     * @param cap the most channels kept open, at least 1, or 0 for no cap
     */
    public Handles(final int cap) {
        this(cap, path -> FileChannel.open(path, StandardOpenOption.READ));
    }

    /**
     * For tests: a pool of channels that {@code opener} opens, so a test can fail a read on demand.
     *
     * @param cap    the most channels kept open, at least 1, or 0 for no cap
     * @param opener opens a file for reading
     */
    public Handles(final int cap, final Opener opener) {
        if (cap < 0) {
            throw new IllegalArgumentException("A handle cap must be 0 (none) or positive: " + cap);
        }
        this.cap = cap;
        this.opener = opener;
    }

    /**
     * Opens a file for reading.
     */
    @FunctionalInterface
    public interface Opener {

        /**
         * Opens {@code path} for reading.
         *
         * @param path the file
         * @return its channel
         * @throws IOException as the open fails
         */
        FileChannel open(Path path) throws IOException;
    }

    /**
     * Opens {@code path} for reading: a handle holding its channel, open and leased by no read.
     *
     * @param path the file
     * @return the handle
     * @throws IOException as the open or reading the file's attributes fails
     */
    public Handle open(final Path path) throws IOException {
        final var channel = opener.open(path);
        try {
            final var attributes = Files.readAttributes(path, BasicFileAttributes.class);
            final var handle = new Handle(path, Identity.of(attributes), !attributes.isRegularFile(), channel,
                    channel.size());
            final List<FileChannel> trimmed;
            synchronized (this) {
                open++;
                idle.add(handle);
                trimmed = trim();
            }
            trimmed.forEach(Handles::quiet);
            return handle;
        } catch (final IOException error) {
            channel.close();
            throw error;
        }
    }

    /**
     * The channel of {@code handle}, opened again when it was closed, held until {@link #release}. The file is opened
     * outside the pool's lock, so a slow open holds up no other handle; of two leases opening one handle at once, the
     * first channel is kept and the other closed.
     *
     * @param handle the handle
     * @return the open channel
     * @throws IOException as the open fails; {@link Changed} when the path names another file now; and a closed
     *                     handle's {@code ClosedChannelException}
     */
    public FileChannel lease(final Handle handle) throws IOException {
        synchronized (this) {
            if (handle.closed) {
                throw new ClosedChannelException();
            }
            if (handle.channel != null && !handle.channel.isOpen()) {
                // Closed under a read by an interrupt: dropped, and opened again below.
                idle.remove(handle);
                handle.channel = null;
                open--;
            }
            // Held from here, so neither a trim nor a close shuts the channel this lease returns.
            handle.leases++;
            idle.remove(handle);
            if (handle.channel != null) {
                return handle.channel;
            }
        }
        final FileChannel opened;
        try {
            opened = handle.reopen(opener);
        } catch (final IOException error) {
            release(handle);
            throw error;
        }
        final FileChannel channel;
        final List<FileChannel> trimmed;
        synchronized (this) {
            if (handle.channel == null) {
                handle.channel = opened;
                open++;
            }
            channel = handle.channel;
            trimmed = trim();
        }
        if (channel != opened) {
            quiet(opened);
        }
        trimmed.forEach(Handles::quiet);
        return channel;
    }

    /**
     * Ends a lease of {@code handle}'s channel.
     *
     * @param handle the handle
     */
    public void release(final Handle handle) {
        final List<FileChannel> closing;
        synchronized (this) {
            handle.leases--;
            if (handle.leases > 0 || handle.channel == null) {
                return;
            }
            if (handle.closed) {
                closing = List.of(shut(handle));
            } else {
                idle.add(handle);
                closing = trim();
            }
        }
        closing.forEach(Handles::quiet);
    }

    /**
     * Closes {@code handle}: its channel now, or when its last lease ends. A second close does nothing.
     *
     * @param handle the handle
     */
    public void close(final Handle handle) {
        final FileChannel closing;
        synchronized (this) {
            if (handle.closed) {
                return;
            }
            handle.closed = true;
            if (handle.leases > 0 || handle.channel == null) {
                return;
            }
            closing = shut(handle);
        }
        quiet(closing);
    }

    /**
     * The channels open now, leased or idle.
     *
     * @return the count
     */
    public synchronized int count() {
        return open;
    }

    /**
     * Takes idle channels from their handles, least recently used first, until the open ones are within the cap.
     *
     * @return the channels taken, for the caller to close once it holds no lock
     */
    private List<FileChannel> trim() {
        final var taken = new ArrayList<FileChannel>();
        if (cap == 0) {
            return taken;
        }
        final var iterator = idle.iterator();
        while (open > cap && iterator.hasNext()) {
            final var handle = iterator.next();
            if (handle.pinned) {
                continue;
            }
            iterator.remove();
            taken.add(handle.channel);
            handle.channel = null;
            open--;
        }
        return taken;
    }

    /**
     * Takes {@code handle}'s channel from it, for the caller to close once it holds no lock.
     */
    private FileChannel shut(final Handle handle) {
        idle.remove(handle);
        final var channel = handle.channel;
        handle.channel = null;
        open--;
        return channel;
    }

    private static void quiet(final FileChannel channel) {
        try {
            channel.close();
        } catch (final IOException ignored) {
            // Nothing more is read through it.
        }
    }

    /**
     * Thrown when a path, opened again, names a file other than the one first opened.
     */
    public static final class Changed extends IOException {

        Changed(final Path path) {
            super("File " + path + " changed since it was opened");
        }
    }

    /**
     * What tells one file from another at a path: its file key where the platform has one, its size and modified
     * time always.
     */
    private record Identity(Object key, long size, FileTime modified) {

        static Identity of(final BasicFileAttributes attributes) {
            return new Identity(attributes.fileKey(), attributes.size(), attributes.lastModifiedTime());
        }
    }

    /**
     * One open file: its path, the identity it was opened with, and its channel when open. Guarded by its pool.
     */
    public static final class Handle {

        private final Path path;
        private final Identity identity;
        private final boolean pinned;
        private final long length;
        private FileChannel channel;
        private int leases;
        private boolean closed;

        private Handle(final Path path, final Identity identity, final boolean pinned, final FileChannel channel,
                final long length) {
            this.path = path;
            this.identity = identity;
            this.pinned = pinned;
            this.channel = channel;
            this.length = length;
        }

        /**
         * The file's size when it was opened.
         *
         * @return the size
         */
        public long length() {
            return length;
        }

        private FileChannel reopen(final Opener opener) throws IOException {
            final var channel = opener.open(path);
            try {
                final var attributes = Files.readAttributes(path, BasicFileAttributes.class);
                if (!Objects.equals(Identity.of(attributes), identity)) {
                    throw new Changed(path);
                }
                return channel;
            } catch (final IOException error) {
                channel.close();
                throw error;
            }
        }
    }
}
