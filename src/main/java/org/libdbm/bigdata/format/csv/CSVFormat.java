package org.libdbm.bigdata.format.csv;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.scan.Context;
import org.libdbm.bigdata.scan.Format;
import org.libdbm.bigdata.scan.Scan;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;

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
