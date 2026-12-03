package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.storage.Input;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * The column chunks of one row group read in merged ranges: chunks no more than {@link ParquetOptions#gap} apart, and
 * together no more than {@link ParquetOptions#span}, are one {@link Block}, read with one storage read when the first
 * of them is needed. Its bytes are taken from the read's {@link Budget} whole and given back when the last of its
 * chunks is closed. A chunk that would not be read whole by itself (over the page cap), or that the file's
 * {@link Tail} holds, is left out. Any read outside a loaded block goes to the file; the file is not closed with this
 * view of it.
 */
final class Blocks implements Input {

    private final Input input;
    private final List<Block> blocks;
    private final Budget budget;

    private Blocks(final Input input, final List<Block> blocks, final Budget budget) {
        this.input = input;
        this.blocks = blocks;
        this.budget = budget;
    }

    /**
     * Where a column chunk's pages start: its dictionary page when it has one, else its first data page.
     *
     * @param metadata the chunk's metadata
     * @return the file offset
     */
    static long start(final ColumnMetaData metadata) {
        final var dictionary = metadata.dictionaryOffset();
        return dictionary != null && dictionary > 0 ? dictionary : metadata.dataOffset();
    }

    /**
     * {@code input} with the chunks {@code chunks} merged as {@code options} say, or {@code input} itself when no two
     * of them merge.
     *
     * @param input   the file
     * @param chunks  the metadata of the chunks a row group's read takes
     * @param options the gap, the span and the page cap
     * @param budget  the read's budget
     * @return the view
     */
    static Input of(final Input input, final List<ColumnMetaData> chunks, final ParquetOptions options,
            final Budget budget) {
        if (options.gap() < 0 || chunks.size() < 2) {
            return input;
        }
        // Within the read's budget, which starts at the page cap.
        final var limit = Math.min(Math.min(options.span(), options.page()), Columns.LONGEST);
        final var ranges = new ArrayList<long[]>();
        for (final var metadata : chunks) {
            final var offset = start(metadata);
            final var size = metadata.compressed();
            if (offset < 0 || size <= 0 || size > options.page() || size > limit
                    || input instanceof Tail tail && tail.holds(offset, size)) {
                continue;
            }
            ranges.add(new long[]{offset, size});
        }
        ranges.sort(Comparator.comparingLong(range -> range[0]));
        final var blocks = new ArrayList<Block>();
        var members = new ArrayList<long[]>();
        for (final var range : ranges) {
            if (!members.isEmpty()) {
                final var first = members.getFirst()[0];
                final var last = members.getLast();
                final var end = last[0] + last[1];
                if (range[0] < end || range[0] - end > options.gap() || range[0] + range[1] - first > limit) {
                    add(blocks, members);
                    members = new ArrayList<>();
                }
            }
            members.add(range);
        }
        add(blocks, members);
        return blocks.isEmpty() ? input : new Blocks(input, blocks, budget);
    }

    /**
     * Adds a block of {@code members} when there are two or more: a chunk alone is read as it was.
     */
    private static void add(final List<Block> blocks, final List<long[]> members) {
        if (members.size() < 2) {
            return;
        }
        final var start = members.getFirst()[0];
        final var last = members.getLast();
        blocks.add(new Block(start, last[0] + last[1] - start, members.stream().mapToLong(range -> range[0])
                .toArray()));
    }

    private Block find(final long offset, final long size) {
        for (final var block : blocks) {
            if (block.member(offset) && offset + size <= block.start + block.length) {
                return block;
            }
        }
        return null;
    }

    /**
     * The bytes of the chunk of {@code size} bytes at {@code offset}, read with its block when it has one, or those
     * the tail holds.
     *
     * @param offset where the chunk starts
     * @param size   its size
     * @return the bytes and where in them the chunk starts, or null when the chunk is to be read by itself
     */
    Slice slice(final long offset, final long size) {
        if (input instanceof Tail tail && tail.holds(offset, size)) {
            return new Slice(tail.bytes(), tail.index(offset));
        }
        final var block = find(offset, size);
        if (block == null) {
            return null;
        }
        final var bytes = block.load(input, budget);
        return bytes == null ? null : new Slice(bytes, (int) (offset - block.start));
    }

    /**
     * Ends the chunk at {@code offset}'s use of its block: the block's bytes are given back once all its chunks have
     * ended.
     *
     * @param offset where the chunk starts
     */
    void release(final long offset) {
        for (final var block : blocks) {
            if (block.member(offset)) {
                block.release(budget);
                return;
            }
        }
    }

    @Override
    public long length() {
        return input.length();
    }

    @Override
    public Result<byte[], ErrorDetails> read(final long offset, final int count) {
        for (final var block : blocks) {
            final var bytes = block.held();
            if (bytes != null && offset >= block.start && count >= 0 && offset + count <= block.start + block.length) {
                final var from = (int) (offset - block.start);
                return Result.ok(Arrays.copyOfRange(bytes, from, from + count));
            }
        }
        return input.read(offset, count);
    }

    @Override
    public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
        return input.stream(offset);
    }

    /**
     * Does nothing: the file belongs to the read, which closes it.
     */
    @Override
    public void close() {
    }

    /**
     * A chunk's bytes: an array, and where in it the chunk starts.
     *
     * @param bytes the array, which the caller does not change
     * @param base  where the chunk starts in it
     */
    record Slice(byte[] bytes, int base) {
    }

    /**
     * The merged range of some chunks: read once, held until every chunk has ended.
     */
    private static final class Block {

        private final long start;
        private final long length;
        private final long[] members;
        private int left;
        private boolean loaded;
        private byte[] bytes;
        private boolean taken;

        Block(final long start, final long length, final long[] members) {
            this.start = start;
            this.length = length;
            this.members = members;
            this.left = members.length;
        }

        boolean member(final long offset) {
            for (final var member : members) {
                if (member == offset) {
                    return true;
                }
            }
            return false;
        }

        synchronized byte[] held() {
            return bytes;
        }

        /**
         * The block's bytes, read the first time; null when the budget cannot hold them or the read was short, so
         * each chunk is read by itself. A failed read throws, as a chunk's own read would.
         */
        synchronized byte[] load(final Input input, final Budget budget) {
            if (loaded) {
                return bytes;
            }
            loaded = true;
            if (!budget.take(length)) {
                return null;
            }
            final var read = input.read(start, (int) length);
            if (read instanceof Ok<byte[], ErrorDetails>(var value) && value.length == length) {
                bytes = value;
                taken = true;
                return bytes;
            }
            budget.give(length);
            Malformed.unwrap(read);
            return null;
        }

        synchronized void release(final Budget budget) {
            left--;
            if (left == 0) {
                bytes = null;
                if (taken) {
                    taken = false;
                    budget.give(length);
                }
            }
        }
    }
}
