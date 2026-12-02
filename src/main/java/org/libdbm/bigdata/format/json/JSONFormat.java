package org.libdbm.bigdata.format.json;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Result;
import org.libdbm.bigdata.scan.Context;
import org.libdbm.bigdata.scan.Format;
import org.libdbm.bigdata.scan.Scan;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;

import java.util.Set;

/**
 * The JSON {@link Format}: files with the {@code json}, {@code jsonl} or {@code ndjson} extension, each read as its
 * content is laid out (an array, JSON Lines, or objects one after another), whatever the extension.
 */
public final class JSONFormat implements Format {

    /**
     * The format, as {@code ServiceLoader} makes it.
     */
    public JSONFormat() {
    }

    @Override
    public String name() {
        return "json";
    }

    @Override
    public Set<String> extensions() {
        return Set.of("json", "jsonl", "ndjson");
    }

    @Override
    public Result<Scan, ErrorDetails> open(final Storage storage, final Location location, final Context context) {
        return Result.ok(JSONScan.of(storage, location, JSONOptions.defaults()));
    }
}
