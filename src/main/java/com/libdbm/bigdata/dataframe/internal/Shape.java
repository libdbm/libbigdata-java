package com.libdbm.bigdata.dataframe.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.Catalog;
import com.libdbm.bigdata.sql.internal.PhysicalPlan;
import com.libdbm.bigdata.sql.internal.logical.LogicalPlan;
import com.libdbm.bigdata.sql.internal.planner.PhysicalPlanBuilder;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * The schema an operation gives a frame, derived ahead of execution without touching data.
 */
public final class Shape {

    private Shape() {
    }

    /**
     * The schema {@code build} lowers to over scans of empty tables of {@code schemas}, its fields still qualified by
     * side, through the physical builder that runs it. The optimizer rules, which leave the schema as it is, are not
     * run: a scan of a joined schema holds {@code name} twice, which a projection by name cannot narrow.
     *
     * @param schemas the schemas of the inputs, in order
     * @param build   the plan over one scan per input
     * @return the schema, or an Err as {@code build} and the physical builder give
     */
    public static Result<Schema, ErrorDetails> of(final List<Schema> schemas,
                                                  final Function<List<LogicalPlan>, Result<LogicalPlan, ErrorDetails>> build) {
        final var catalog = new Catalog();
        final var scans = new ArrayList<LogicalPlan>(schemas.size());
        for (var i = 0; i < schemas.size(); i++) {
            final var key = "input" + i;
            catalog.register(key, Table.empty(key, schemas.get(i)));
            scans.add(new LogicalPlan.Scan(key, null, schemas.get(i)));
        }
        return build.apply(scans)
                .then(plan -> new PhysicalPlanBuilder(catalog, EngineOptions.defaults()).build(plan))
                .map(PhysicalPlan::schema);
    }

    /**
     * The schema {@code operation} lowers to over {@code input} (see {@link #of}).
     *
     * @param input     the schema of the operation's input
     * @param operation the operation
     * @return the schema, or an Err as {@link #of} gives
     */
    public static Result<Schema, ErrorDetails> over(final Schema input, final Operation operation) {
        return of(List.of(input), scans -> operation.lower(scans.getFirst()));
    }
}
