package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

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
