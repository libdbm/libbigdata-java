package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * A {@link Scan} of one JSON or JSON Lines file. Batches push the projection
 * down; a read applies the caps and limit and then selects the projection, so a missing column is INVALID as it is
 * for Parquet and CSV. JSON cannot prune by statistics, so a filter is left for the plan to apply.
 */
public final class JSONScan implements Scan {

    private static final int PEEK = 512;

    private final Storage storage;
    private final Location location;
    private final JSONReader reader;

    private JSONScan(final Storage storage, final Location location, final JSONOptions options) {
        this.storage = storage;
        this.location = location;
        this.reader = new JSONReader(options);
    }

    /**
     * A scan of the file at {@code location} in {@code storage}, read with {@code options}.
     *
     * @param storage  where the file is
     * @param location the file, of any name: its layout is read from its content
     * @param options  how to read
     * @return the scan
     */
    public static JSONScan of(final Storage storage, final Location location, final JSONOptions options) {
        return new JSONScan(storage, location, options);
    }

    @Override
    public String label() {
        return "JSON";
    }

    /**
     * The schema, from a leading batch.
     *
     * @return the schema, empty for a file with no records, or the failure to read it
     */
    @Override
    public Result<Optional<Schema>, ErrorDetails> schema() {
        try (var batches = reader.batches(storage, location, PEEK, ScanOptions.defaults(), null)) {
            final var first = batches.findFirst();
            if (first.isEmpty()) {
                return Result.ok(Optional.empty());
            }
            if (!(first.get() instanceof Ok<Table, ErrorDetails>(var table))) {
                return first.get().cast();
            }
            return Result.ok(Optional.of(table.schema()));
        }
    }

    @Override
    public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
            final RowFilter filter) {
        return reader.batches(storage, location, size, new ScanOptions(null, null, projection, null, null), null);
    }

    @Override
    public Result<Table, ErrorDetails> read(final ScanOptions options) {
        if (Integer.valueOf(0).equals(options.limit())) {
            // A JSON source's columns are inferred from its rows: one is read for them, then put in projection order
            // as a read of rows puts them.
            final var none = Scan.super.read(options);
            return options.projection() == null ? none : none.then(table -> table.select(options.projection()));
        }
        return reader.read(storage, location, new ScanOptions(options.maxRows(), options.maxBytes(), null, null,
                options.limit())).then(table -> {
                    if (options.projection() == null) {
                        return Result.ok(table);
                    }
                    final Result<Table, ErrorDetails> unknown = Records.unknown(table.schema(), options.projection());
                    return unknown != null ? unknown : table.select(options.projection());
                });
    }
}
