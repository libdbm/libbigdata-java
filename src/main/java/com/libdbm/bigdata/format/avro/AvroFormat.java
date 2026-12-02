package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.Set;

/**
 * The Avro {@link Format}: files with the {@code avro} extension, read with the default options.
 */
public final class AvroFormat implements Format {

    /**
     * The format, as {@code ServiceLoader} makes it.
     */
    public AvroFormat() {
    }

    @Override
    public String name() {
        return "avro";
    }

    @Override
    public Set<String> extensions() {
        return Set.of("avro");
    }

    @Override
    public Result<Scan, ErrorDetails> open(final Storage storage, final Location location, final Context context) {
        return Result.ok(AvroScan.builder(storage, location).build());
    }
}
