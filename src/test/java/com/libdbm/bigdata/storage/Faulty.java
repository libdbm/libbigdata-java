package com.libdbm.bigdata.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A file channel whose next read through its own position fails once {@code armed} is set, after which it is clear
 * again; everything else is {@code channel}'s.
 */
final class Faulty extends FileChannel {

    private final FileChannel channel;
    private final AtomicBoolean armed;

    Faulty(final FileChannel channel, final AtomicBoolean armed) {
        this.channel = channel;
        this.armed = armed;
    }

    @Override
    public int read(final ByteBuffer buffer) throws IOException {
        if (armed.compareAndSet(true, false)) {
            throw new IOException("Injected read fault");
        }
        return channel.read(buffer);
    }

    @Override
    public long read(final ByteBuffer[] buffers, final int offset, final int length) throws IOException {
        return channel.read(buffers, offset, length);
    }

    @Override
    public int write(final ByteBuffer buffer) throws IOException {
        return channel.write(buffer);
    }

    @Override
    public long write(final ByteBuffer[] buffers, final int offset, final int length) throws IOException {
        return channel.write(buffers, offset, length);
    }

    @Override
    public long position() throws IOException {
        return channel.position();
    }

    @Override
    public FileChannel position(final long position) throws IOException {
        channel.position(position);
        return this;
    }

    @Override
    public long size() throws IOException {
        return channel.size();
    }

    @Override
    public FileChannel truncate(final long size) throws IOException {
        channel.truncate(size);
        return this;
    }

    @Override
    public void force(final boolean metadata) throws IOException {
        channel.force(metadata);
    }

    @Override
    public long transferTo(final long position, final long count, final WritableByteChannel target)
            throws IOException {
        return channel.transferTo(position, count, target);
    }

    @Override
    public long transferFrom(final ReadableByteChannel source, final long position, final long count)
            throws IOException {
        return channel.transferFrom(source, position, count);
    }

    @Override
    public int read(final ByteBuffer buffer, final long position) throws IOException {
        return channel.read(buffer, position);
    }

    @Override
    public int write(final ByteBuffer buffer, final long position) throws IOException {
        return channel.write(buffer, position);
    }

    @Override
    public MappedByteBuffer map(final MapMode mode, final long position, final long size) throws IOException {
        return channel.map(mode, position, size);
    }

    @Override
    public FileLock lock(final long position, final long size, final boolean shared) throws IOException {
        return channel.lock(position, size, shared);
    }

    @Override
    public FileLock tryLock(final long position, final long size, final boolean shared) throws IOException {
        return channel.tryLock(position, size, shared);
    }

    @Override
    protected void implCloseChannel() throws IOException {
        channel.close();
    }
}
