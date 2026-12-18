package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.internal.Prefix;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;

/**
 * A format-neutral, lazy scan over a source. The SQL engine depends on this contract instead of concrete format
 * readers, so adding a format means implementing {@code Scan} and registering a {@link Format}, not editing query
 * planning.
 *
 * <p>Projection and filtering are best-effort: a reader applies whichever it supports natively (Parquet pushes both
 * down, CSV selects columns, JSON does neither), and the query plan still applies the exact filter and projection,
 * so correctness never depends on pushdown.
 */
public interface Scan {

    /**
     * The batch size when a caller does not choose one.
     */
    int BATCH = 10_000;

    /**
     * The source's full, unprojected schema, found as cheaply as the format allows (a Parquet footer, the first
     * batch of a CSV or JSON file).
     *
     * @return the schema, or empty when the source is empty or its schema cannot be found without reading it all
     */
    Result<Optional<Schema>, ErrorDetails> schema();

    /**
     * The source's row count from its metadata alone (a Parquet footer, an Iceberg snapshot's summary), for the
     * planner's estimates. The default reads nothing and says nothing.
     *
     * @return the count, or empty when the format cannot say without reading the rows, or the failure to read the
     * metadata
     */
    default Result<OptionalLong, ErrorDetails> rows() {
        return Result.ok(OptionalLong.empty());
    }

    /**
     * The source's live rows, exactly, from its metadata alone (a Parquet footer, a Delta log's file statistics less
     * its deletion vectors, an Iceberg snapshot's data files when no delete file applies), reading no column data:
     * Where {@link #rows} is an estimate, this is the count a read of every row gives, so a scan
     * with a filter of its own, whose reads skip what the filter prunes, says nothing. The default reads nothing and
     * says nothing, so the rows are read and counted.
     *
     * @return the count, or empty when the metadata cannot say, or the failure to read the metadata
     */
    default Result<OptionalLong, ErrorDetails> count() {
        return Result.ok(OptionalLong.empty());
    }

    /**
     * The source one table at a time, in bounded memory. The stream is lazy and holds resources: close it.
     *
     * @param size       the most rows in a batch
     * @param projection the columns to read, in order; null for all
     * @param filter     rows to skip by statistics, best-effort; null for none
     * @return the batches; a failure ends the stream with an Err
     */
    Stream<Result<Table, ErrorDetails>> batches(int size, List<String> projection, RowFilter filter);

    /**
     * How the caps name this scan in a failure.
     *
     * @return the label, such as {@code Parquet result}
     */
    default String label() {
        return "Scan result";
    }

    /**
     * The whole source in one table, under the caps and limit of {@code options}. The default drains
     * {@link #batches}, counting only the columns and rows kept toward the caps, and stops once it has the limit; a
     * format that reads faster eagerly overrides it. A limit of 0 reads one row for its columns, so they are those a
     * read of rows gives, in the same order.
     *
     * @param options the caps, projection and filter
     * @return the table (an empty one of the projected schema, in projection order, when there are no batches), or
     * an Err of kind LIMIT when a cap is passed, INVALID for a projected column an empty source lacks, or the
     * first failed batch's error
     */
    default Result<Table, ErrorDetails> read(final ScanOptions options) {
        if (Integer.valueOf(0).equals(options.limit())) {
            // No rows, with the columns a read of rows gives, in its order: a scan's batches decide that order, so
            // one row is read for them.
            final var one = ScanOptions.builder().limit(1).maxRows(null).maxBytes(null).build();
            return Prefix.read(batches(1, options.projection(), options.filter()), one, label(), () -> empty(options))
                    .map(table -> table.slice(0, 0));
        }
        return Prefix.read(batches(BATCH, options.projection(), options.filter()), options, label(), () -> empty(
                options));
    }

    /**
     * The result of a read that found no rows: the source's columns, or the projected ones in projection order.
     */
    private Result<Table, ErrorDetails> empty(final ScanOptions options) {
        return schema().then(found -> {
            if (found.isEmpty() || options.projection() == null) {
                return Result.ok(Table.empty("table", new Schema(found.map(Schema::fields).orElse(List.of()))));
            }
            // A name the source lacks is refused.
            final var fields = new ArrayList<Field>();
            final var missing = new ArrayList<String>();
            for (final var name : options.projection()) {
                found.get().field(name).ifPresentOrElse(fields::add, () -> missing.add(name));
            }
            return missing.isEmpty() ? Result.ok(Table.empty("table", new Schema(fields)))
                    : Result.fail(Kind.INVALID, "Unknown column(s) in projection: " + String.join(", ", missing));
        });
    }
}
