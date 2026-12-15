package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;

import java.util.Set;
import java.util.function.Predicate;

/**
 * What one staged DELETE, UPDATE or MERGE read of a Delta table, for the conflict rule at the transaction's commit: the
 * base files whose rows it read or decided by their partition values (not those its statistics passed over), the
 * filter that pruned it, and whether a file holds a row its predicate matches (MERGE's: a target key among the source
 * keys).
 *
 * @param files   the paths of the files read
 * @param filter  the filter pruning the predicate by statistics, or null for none
 * @param schema  the schema {@code filter}'s statistics are read in: the log's
 * @param mapped  the same schema as the data files are written, which keys their statistics ({@link Commits#written}),
 *                null for a table that does not map its columns by name
 * @param matches whether a file's live rows hold a row the predicate matches; it may throw a {@code Malformed}
 */
public record Footprint(Set<String> files, RowFilter filter, Schema schema, Schema mapped, Predicate<Add> matches) {

    /**
     * Copies the files.
     *
     * @param files   the paths of the files read
     * @param filter  the filter, or null
     * @param schema  the schema
     * @param mapped  the schema as the data files are written, or null
     * @param matches the predicate over a file
     */
    public Footprint {
        files = Set.copyOf(files);
    }
}
