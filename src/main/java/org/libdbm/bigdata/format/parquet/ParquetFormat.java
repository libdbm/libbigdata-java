package org.libdbm.bigdata.format.parquet;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.scan.Context;
import org.libdbm.bigdata.scan.Format;
import org.libdbm.bigdata.scan.Scan;
import org.libdbm.bigdata.scan.internal.Held;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;

import java.util.Set;

/**
 * The Parquet {@link Format}: files with the {@code parquet} extension, read with the default options; a scan keeps the
 * file its schema read opens for its first read when the context holds a {@code Held}.
 */
public final class ParquetFormat implements Format {

    /**
     * The format, as {@code ServiceLoader} makes it.
     */
    public ParquetFormat() {
    }

    @Override
    public String name() {
        return "parquet";
    }

    @Override
    public Set<String> extensions() {
        return Set.of("parquet");
    }

    @Override
    public Result<Scan, ErrorDetails> open(final Storage storage, final Location location, final Context context) {
        return Result.ok(ParquetScan.builder(storage, location).held(context.find(Held.class).orElse(null)).build());
    }
}
