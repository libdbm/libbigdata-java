package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.Set;

/**
 * The CSV {@link Format}: files with the {@code csv} extension, read with the default options.
 */
public final class CSVFormat implements Format {

    /**
     * The format, as {@code ServiceLoader} makes it.
     */
    public CSVFormat() {
    }

    @Override
    public String name() {
        return "csv";
    }

    @Override
    public Set<String> extensions() {
        return Set.of("csv");
    }

    @Override
    public Result<Scan, ErrorDetails> open(final Storage storage, final Location location, final Context context) {
        return Result.ok(CSVScan.builder(storage, location).build());
    }
}
