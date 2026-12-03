package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.scan.Mutations;
import com.libdbm.bigdata.scan.Scan;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

/**
 * A table format over in-memory tables, for testing the engine's DML: it holds each location it is given, reads the
 * table there as it is now, and writes it through its {@link TestMutations}. It keeps the contexts it was handed.
 */
final class TestFormat implements Format {

    private final Map<String, TestMutations> tables;
    private final List<Context> contexts = new ArrayList<>();

    /**
     * A format holding {@code tables}.
     *
     * @param tables the writes of each table, by its location as text (such as {@code mem://lake/t})
     */
    TestFormat(final Map<String, TestMutations> tables) {
        this.tables = Map.copyOf(tables);
    }

    /**
     * The contexts the engine passed, in order.
     */
    synchronized List<Context> contexts() {
        return List.copyOf(contexts);
    }

    @Override
    public String name() {
        return "test";
    }

    @Override
    public Set<String> extensions() {
        return Set.of();
    }

    @Override
    public Result<Boolean, ErrorDetails> holds(final Storage storage, final Location location) {
        return Result.ok(tables.containsKey(location.toString()));
    }

    @Override
    public synchronized Result<Scan, ErrorDetails> open(final Storage storage, final Location location,
            final Context context) {
        contexts.add(context);
        final var table = tables.get(location.toString()).table();
        return Result.ok(new Scan() {
            @Override
            public Result<Optional<Schema>, ErrorDetails> schema() {
                return Result.ok(Optional.of(table.schema()));
            }

            @Override
            public Stream<Result<Table, ErrorDetails>> batches(final int size, final List<String> projection,
                    final RowFilter filter) {
                return table.chunks(size).stream().map(chunk -> Table.of("t", chunk.columns(), chunk.schema())
                        .then(batch -> projection == null ? Result.ok(batch) : batch.select(projection)));
            }
        });
    }

    @Override
    public synchronized Optional<Mutations> mutations(final Storage storage, final Location location,
            final Context context) {
        contexts.add(context);
        return Optional.of(tables.get(location.toString()));
    }
}
