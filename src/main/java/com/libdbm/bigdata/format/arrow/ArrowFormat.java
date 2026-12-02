package com.libdbm.bigdata.format.arrow;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.Set;

/**
 * The Arrow IPC {@link Format}: files with the {@code arrow} and {@code feather} extensions (the file format), the
 * {@code arrows} extension (the stream format), and {@code ipc} (either). Each is read by its magic whatever its
 * extension, with the scan's defaults.
 */
public final class ArrowFormat implements Format {

    /**
     * The format, as {@code ServiceLoader} makes it.
     */
    public ArrowFormat() {
    }

    @Override
    public String name() {
        return "arrow";
    }

    @Override
    public Set<String> extensions() {
        return Set.of("arrow", "feather", "arrows", "ipc");
    }

    @Override
    public Result<Scan, ErrorDetails> open(final Storage storage, final Location location, final Context context) {
        return Result.ok(ArrowScan.builder(storage, location).build());
    }
}
