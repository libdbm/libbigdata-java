package org.libdbm.bigdata.sql.internal.spill;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.core.Schema;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A finished spill file, read back one batch at a time. It holds the file's bytes of the budget until it is
 * {@link #delete deleted}.
 */
public final class Run {

    private final Path path;
    private final Schema schema;
    private final boolean stored;
    private final SpillBudget budget;
    private final long bytes;
    private final Codec codec;
    private final AtomicBoolean released = new AtomicBoolean();

    /**
     * A run of the file at {@code path}.
     *
     * @param path   the file
     * @param schema the schema of the batches
     * @param stored whether the spill wrote the file: false for a spill finished with no rows, which has none
     * @param budget the budget the file is charged to
     * @param bytes  the bytes it is charged
     * @param codec  the format of the file
     */
    public Run(final Path path, final Schema schema, final boolean stored, final SpillBudget budget, final long bytes,
               final Codec codec) {
        this.path = path;
        this.schema = schema;
        this.stored = stored;
        this.budget = budget;
        this.bytes = bytes;
        this.codec = codec;
    }

    /**
     * The file.
     *
     * @return the path
     */
    public Path path() {
        return path;
    }

    /**
     * The schema of the batches.
     *
     * @return the schema
     */
    public Schema schema() {
        return schema;
    }

    /**
     * Whether the spill wrote a file.
     *
     * @return false for a run with no rows
     */
    public boolean stored() {
        return stored;
    }

    /**
     * A reader of the run's batches, each carrying the run's schema, read from the file as they are asked for.
     * Refreshes the session's live marker.
     *
     * @return the reader, giving no batches for a run with no file, or an Err of kind IO when the file the spill
     * wrote is gone: reading it as empty would silently drop a partition
     */
    public Result<Codec.Reader, ErrorDetails> read() {
        if (!stored) {
            return Result.ok(Codec.Reader.of(List.of()));
        }
        if (!Files.exists(path)) {
            return Result.fail(Kind.IO, "Spill run \"" + path + "\" was finalized but its file is missing; it was "
                    + "deleted after finalization (results would be silently wrong). Use a per-session spill "
                    + "directory.");
        }
        Session.touch(path.getParent());
        return codec.reader(path, schema, bytes);
    }

    /**
     * Delete the file and release its bytes once it is gone; the bytes are released once, however often this is
     * called.
     *
     * @return Ok, or an Err of kind IO when the file cannot be deleted: its bytes stay charged, as it stays on disk,
     * until a later call deletes it
     */
    public Result<Void, ErrorDetails> delete() {
        try {
            Files.deleteIfExists(path);
            if (!released.getAndSet(true)) {
                budget.release(bytes);
            }
            return Result.ok(null);
        } catch (final IOException error) {
            return Result.fail(Kind.IO, "Failed to delete spill file \"" + path + "\": " + error, error);
        }
    }
}
