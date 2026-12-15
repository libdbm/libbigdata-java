package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaFormat;
import com.libdbm.bigdata.format.delta.DeltaMutations;
import com.libdbm.bigdata.format.delta.DeltaWriter;
import com.libdbm.bigdata.format.iceberg.IcebergFormat;
import com.libdbm.bigdata.format.iceberg.IcebergMutations;
import com.libdbm.bigdata.format.iceberg.IcebergWriter;
import com.libdbm.bigdata.scan.Format;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.internal.planner.Converter;
import com.libdbm.bigdata.sql.parser.Statement.AlterTable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * {@code ALTER TABLE}: an engine table's columns or name changed in its catalog, answered with the one-row
 * {@code result} {@code ALTER TABLE name}, as DROP TABLE answers. A name registered from a file or a table is read
 * through its source, so ALTER changes it no more than DML does; RENAME TO renames a lake table's registration, its
 * files as they are. A view reads the table by name each time it runs, so no change waits for one.
 */
public final class Alter {

    // The formats whose tables a registration names: the registration is renamed, the files untouched.
    private static final Format DELTA = new DeltaFormat();
    private static final Format ICEBERG = new IcebergFormat();

    private final Catalog catalog;
    private final EngineOptions options;

    /**
     * An ALTER over {@code catalog} under the engine's {@code options}.
     *
     * @param catalog the tables the statement changes
     * @param options the engine's settings: its mounts
     */
    public Alter(final Catalog catalog, final EngineOptions options) {
        this.catalog = catalog;
        this.options = options;
    }

    /**
     * Run {@code statement}.
     *
     * @param statement the statement
     * @return the one-row {@code result} of an engine table, or {@code version} of a lake table (-1 when nothing was
     * committed); or an Err: MISSING for a table not found, INVALID for a view, a column taken or missing, the last
     * column dropped or a new name taken, and UNSUPPORTED for a DataFrame, properties of an engine table, a name
     * registered from a file or table, RENAME TO of a lake table by path, and a lake table in a transaction
     */
    public Result<Table, ErrorDetails> run(final AlterTable statement) {
        return Malformed.capture(() -> statement.registered() ? registered(statement) : lake(statement));
    }

    /**
     * {@code statement} on the Delta or Iceberg table at the path it names: one commit of the table's metadata,
     * answered with the version committed, as DML answers.
     */
    private Table lake(final AlterTable statement) {
        final var name = statement.target();
        if (catalog.transactional()) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "ALTER TABLE of the lake table " + name + " in a "
                    + "transaction is not supported: a schema change beside writes staged against the old schema is "
                    + "left for later"));
        }
        final var target = Malformed.unwrap(Sources.resolve(name, options));
        final var delta = held(DELTA, target);
        if (!delta && !held(ICEBERG, target)) {
            throw new Malformed(new ErrorDetails(Kind.MISSING, "ALTER TABLE target is not a Delta or Iceberg table: "
                    + name));
        }
        final var action = statement.action();
        if (action instanceof AlterTable.RenameTable) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "ALTER TABLE " + name + " RENAME TO: a table "
                    + "addressed by its path keeps it; storage has no rename, and other engines find the table by "
                    + "its path"));
        }
        if (!delta) {
            final var writer = new IcebergWriter(IcebergMutations.options(Sources.context(options)));
            return version(switch (action) {
                case AlterTable.Add(var column, var guarded) -> writer.addColumn(target.storage(), target.location(),
                        Malformed.unwrap(Converter.field(column)), guarded);
                case AlterTable.Drop(var column, var guarded) -> writer.dropColumn(target.storage(),
                        target.location(), column, guarded);
                case AlterTable.RenameColumn(var old, var column) -> writer.renameColumn(target.storage(),
                        target.location(), old, column);
                case AlterTable.Set(var properties) -> writer.set(target.storage(), target.location(), properties);
                case AlterTable.Unset(var keys, var guarded) -> writer.unset(target.storage(), target.location(),
                        keys, guarded);
                case AlterTable.RenameTable _ -> throw new IllegalStateException("RENAME TO is refused above");
            });
        }
        final var writer = new DeltaWriter(DeltaMutations.options(Sources.context(options)));
        final var version = switch (action) {
            case AlterTable.Add(var column, var guarded) -> writer.addColumn(target.storage(), target.location(),
                    Malformed.unwrap(Converter.field(column)), guarded);
            case AlterTable.Set(var properties) -> writer.set(target.storage(), target.location(), properties);
            case AlterTable.Unset(var keys, var guarded) -> writer.unset(target.storage(), target.location(), keys,
                    guarded);
            case AlterTable.Drop(var column, var guarded) -> writer.dropColumn(target.storage(), target.location(),
                    column, guarded);
            case AlterTable.RenameColumn(var old, var column) -> writer.renameColumn(target.storage(),
                    target.location(), old, column);
            case AlterTable.RenameTable _ -> throw new IllegalStateException("RENAME TO is refused above");
        };
        return version(version);
    }

    /**
     * The one-row {@code version} result of a lake table's {@code committed} version: -1 when nothing was.
     */
    private static Table version(final Result<Long, ErrorDetails> committed) {
        return Malformed.unwrap(IntegerColumn.of("version", DataType.INT64, List.of(Malformed.unwrap(committed)),
                false).then(
                        column -> Table.of("result", List.of(column), new Schema(List.of(Field.of("version",
                                DataType.INT64, false))))));
    }

    /**
     * {@code statement} on the name it registers.
     */
    private Table registered(final AlterTable statement) {
        final var name = statement.target();
        if (catalog.view(name).isPresent()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, name + " is a view: ALTER TABLE changes a table"));
        }
        final var source = catalog.source(name);
        if (source.isPresent()) {
            return sourced(statement, source.get());
        }
        final var table = catalog.table(name);
        if (table.isEmpty()) {
            if (catalog.frame(name).isPresent()) {
                throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, name + " is a registered DataFrame, which "
                        + "ALTER TABLE does not change"));
            }
            throw new Malformed(new ErrorDetails(Kind.MISSING, "Table not found: " + name));
        }
        final var action = statement.action();
        if (action instanceof AlterTable.Set || action instanceof AlterTable.Unset) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "ALTER TABLE " + name + ": an engine table has "
                    + "no TBLPROPERTIES; they are a Delta and Iceberg table's"));
        }
        synchronized (catalog) {
            if (action instanceof AlterTable.RenameTable(var renamed)) {
                taken(name, renamed);
                final var value = table.get();
                catalog.removeTable(name);
                catalog.register(renamed, Malformed.unwrap(Table.of(renamed, value.columns(), value.schema(),
                        value.metadata())));
            } else {
                catalog.register(name, altered(table.get(), name, action));
            }
        }
        return status("ALTER TABLE " + name);
    }

    /**
     * {@code statement} on a name registered from {@code source}: RENAME TO renames a lake table's registration,
     * outside a transaction, as DROP TABLE removes one; any other change is refused, as DML refuses it.
     */
    private Table sourced(final AlterTable statement, final Catalog.Source source) {
        final var name = statement.target();
        if (!(statement.action() instanceof AlterTable.RenameTable(var renamed)) || !lake(source)) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, name + " is registered from " + source.path()
                    + ", which ALTER TABLE does not change; write the table by its path instead"));
        }
        if (catalog.transactional()) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "ALTER TABLE " + name + " RENAME TO in a "
                    + "transaction: " + name + " is attached from a table, and the engine's attachments change "
                    + "outside a transaction only"));
        }
        synchronized (catalog) {
            taken(name, renamed);
            catalog.removeTable(name);
            catalog.removeSource(name);
            catalog.register(renamed, Table.empty(renamed, source.schema()));
            catalog.register(renamed, source);
        }
        return status("ALTER TABLE " + name);
    }

    /**
     * Whether {@code source} is the root of a Delta or Iceberg table; a failure to look is no.
     */
    private boolean lake(final Catalog.Source source) {
        return Sources.resolve(source.path(), options) instanceof Ok<Sources.Target, ErrorDetails>(var target)
                && (held(DELTA, target) || held(ICEBERG, target));
    }

    /**
     * Whether {@code format} holds a table at {@code target}; a failure to look is no.
     */
    private static boolean held(final Format format, final Sources.Target target) {
        return format.holds(target.storage(), target.location()) instanceof Ok<Boolean, ErrorDetails>(var held)
                && held;
    }

    /**
     * Refuses {@code renamed} when a table, view or DataFrame has it (INVALID).
     */
    private void taken(final String name, final String renamed) {
        if (catalog.table(renamed).isPresent() || catalog.source(renamed).isPresent()
                || catalog.view(renamed).isPresent() || catalog.frame(renamed).isPresent()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "ALTER TABLE " + name + " RENAME TO " + renamed + ": "
                    + renamed + " is taken"));
        }
    }

    /**
     * {@code table}, registered as {@code name}, with the column change {@code action} made: ADD appends a column of
     * NULLs, DROP removes one, RENAME COLUMN renames one. Names compare regardless of case. An {@code IF NOT EXISTS}
     * or {@code IF EXISTS} that applies leaves {@code table} as it is.
     */
    private static Table altered(final Table table, final String name, final AlterTable.Action action) {
        return switch (action) {
            case AlterTable.Add(var column, var guarded) -> {
                final var taken = find(table, column.name());
                if (taken.isPresent()) {
                    if (guarded) {
                        yield table;
                    }
                    throw invalid(name, "it has a column " + taken.get().name() + "; " + column.name()
                            + " names it too");
                }
                final var field = Malformed.unwrap(Converter.field(column));
                yield Malformed.unwrap(table.add(Malformed.unwrap(Columns.of(field, Collections.nCopies(table.size(),
                        null))), field));
            }
            case AlterTable.Drop(var column, var guarded) -> {
                final var found = find(table, column);
                if (found.isEmpty()) {
                    if (guarded) {
                        yield table;
                    }
                    throw invalid(name, "it has no column " + column);
                }
                if (table.width() == 1) {
                    throw invalid(name, column + " is its last column; a table keeps at least one");
                }
                final var kept = new ArrayList<String>();
                table.schema().names().stream().filter(other -> !other.equals(found.get().name())).forEach(kept::add);
                yield Malformed.unwrap(table.select(kept));
            }
            case AlterTable.RenameColumn(var old, var column) -> {
                final var found = find(table, old).orElseThrow(() -> invalid(name, "it has no column " + old));
                final var other = find(table, column);
                if (other.isPresent() && !other.get().name().equals(found.name())) {
                    throw invalid(name, "it has a column " + other.get().name() + "; " + column + " names it too");
                }
                yield Malformed.unwrap(table.rename(Map.of(found.name(), column)));
            }
            case AlterTable.RenameTable _,AlterTable.Set _,AlterTable.Unset _ -> throw new IllegalStateException(
                    action + " changes no column");
        };
    }

    /**
     * The field of {@code table} named {@code column}, compared regardless of case.
     */
    private static Optional<Field> find(final Table table, final String column) {
        final var lower = column.toLowerCase(Locale.ROOT);
        return table.schema().fields().stream().filter(field -> field.name().toLowerCase(Locale.ROOT).equals(lower))
                .findFirst();
    }

    private static Malformed invalid(final String name, final String why) {
        return new Malformed(new ErrorDetails(Kind.INVALID, "ALTER TABLE " + name + ": " + why));
    }

    /**
     * A one-row table whose non-null text column {@code result} holds {@code message}.
     */
    private static Table status(final String message) {
        return Malformed.unwrap(StringColumn.of("result", List.of(message), false).then(column -> Table.of("result",
                List.of(column), new Schema(List.of(Field.of("result", DataType.STRING, false))))));
    }
}
