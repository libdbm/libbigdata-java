package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Copies;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.scan.ScanOptions;

import java.util.ArrayList;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * The first {@code limit} rows of a stream of batches as one table, under the caps of the scan options: what a limited
 * read of any source collects.
 */
public final class Prefix {

    private Prefix() {
    }

    /**
     * Collects {@code batches} until {@code options.limit()} rows are held, trimming the last batch, then closes the
     * stream, so no batch past the prefix is read. A batch that fails is the result.
     *
     * @param batches the batches, closed here
     * @param options the limit (null for none) and the caps
     * @param label   what the caps name in a LIMIT failure
     * @param empty   the result when no batch holds a row
     * @return the rows, or the failure
     */
    public static Result<Table, ErrorDetails> read(final Stream<Result<Table, ErrorDetails>> batches,
            final ScanOptions options, final String label, final Supplier<Result<Table, ErrorDetails>> empty) {
        final var tables = new ArrayList<Table>();
        var rows = 0L;
        var bytes = 0L;
        final var limit = options.limit();
        try (batches) {
            for (final var iterator = batches.iterator(); (limit == null || rows < limit) && iterator.hasNext();) {
                final var batch = iterator.next();
                if (!(batch instanceof Ok<Table, ErrorDetails>(var whole))) {
                    return batch;
                }
                final var table = limit != null && rows + whole.size() > limit
                        ? Copies.first(whole, (int) (limit - rows)) : whole;
                rows += table.size();
                bytes += table.memory();
                final var capped = Limits.enforce(rows, bytes, options.maxRows(), options.maxBytes(), label);
                if (!capped.ok()) {
                    return capped.cast();
                }
                tables.add(table);
            }
        }
        return tables.isEmpty() ? empty.get() : Table.concat(tables);
    }
}
