package com.libdbm.bigdata.format.dataset.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.scan.Scan;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * What one file's scan is asked for: the projection and the part of the filter its
 * reader can take. A partition column comes from the path, not the file, so it is in neither.
 *
 * @param projection the columns to read, or null for all
 * @param filter     the filter to prune by, or null for none
 */
public record Pushdown(List<String> projection, RowFilter filter) {

    /**
     * Nothing pushed: every column, no filter.
     */
    private static final Pushdown NONE = new Pushdown(null, null);

    /**
     * Copies the projection.
     *
     * @param projection the columns to read, or null for all
     * @param filter     the filter to prune by, or null for none
     */
    public Pushdown {
        projection = projection == null ? null : List.copyOf(projection);
    }

    /**
     * What {@code scan}, a file holding the partition {@code keys}, is asked for when the dataset is read with
     * {@code projection} and {@code filter}. The file's schema is asked for only when there is either, and a Parquet
     * scan keeps the footer it parses for its read.
     *
     * @param scan       the file's scan
     * @param keys       the file's partition keys
     * @param projection the dataset's projection, or null for all
     * @param filter     the dataset's filter, or null for none
     * @return the pushdown, or the failure to read the file's schema
     */
    public static Result<Pushdown, ErrorDetails> of(final Scan scan, final Set<String> keys,
            final List<String> projection, final RowFilter filter) {
        if (projection == null && filter == null) {
            return Result.ok(NONE);
        }
        final var schema = scan.schema();
        if (!(schema instanceof Ok<Optional<Schema>, ErrorDetails>(var found))) {
            return schema.cast();
        }
        return Result.ok(of(found.map(Schema::names).orElse(List.of()), keys, projection, filter));
    }

    /**
     * What a file of the top-level columns {@code names}, holding the partition {@code keys}, is asked for when the
     * dataset is read with {@code projection} and {@code filter}.
     *
     * @param names      the file's columns, in order
     * @param keys       the file's partition keys
     * @param projection the dataset's projection, or null for all
     * @param filter     the dataset's filter, or null for none
     * @return the pushdown
     */
    public static Pushdown of(final List<String> names, final Set<String> keys, final List<String> projection,
            final RowFilter filter) {
        return new Pushdown(projection(projection, names, keys), filter(filter, names, keys));
    }

    /**
     * The projected columns the file has, less its partition keys; its first column when that leaves none, so its
     * row count survives; null (all) for no projection or a file with no columns.
     */
    private static List<String> projection(final List<String> projection, final List<String> names,
            final Set<String> keys) {
        if (projection == null) {
            return null;
        }
        final var kept = projection.stream().filter(name -> names.contains(name) && !keys.contains(name)).toList();
        if (!kept.isEmpty()) {
            return kept;
        }
        return names.isEmpty() ? null : List.of(names.getFirst());
    }

    /**
     * The part of {@code filter} on the file's own columns, or null for none. A term on another column is one the
     * statistics cannot judge, which keeps every unit: an AND drops it, and an OR holding it keeps all. The file's
     * readers refuse a filter on a column they lack.
     */
    private static RowFilter filter(final RowFilter filter, final List<String> names, final Set<String> keys) {
        return switch (filter) {
            case null -> null;
            case RowFilter.Compare compare -> own(compare.column(), names, keys) ? compare : null;
            case RowFilter.Nulls nulls -> own(nulls.column(), names, keys) ? nulls : null;
            case RowFilter.And and -> {
                final var parts = new ArrayList<RowFilter>();
                for (final var part : and.parts()) {
                    final var kept = filter(part, names, keys);
                    if (kept != null) {
                        parts.add(kept);
                    }
                }
                yield parts.isEmpty() ? null : parts.size() == 1 ? parts.getFirst() : RowFilter.and(parts);
            }
            case RowFilter.Or or -> {
                final var parts = new ArrayList<RowFilter>();
                for (final var part : or.parts()) {
                    final var kept = filter(part, names, keys);
                    if (kept == null) {
                        yield null;
                    }
                    parts.add(kept);
                }
                yield RowFilter.or(parts);
            }
        };
    }

    /**
     * Whether {@code column} is one of the file's own, not a partition key.
     */
    private static boolean own(final String column, final List<String> names, final Set<String> keys) {
        return names.contains(column) && !keys.contains(column);
    }
}
