package com.libdbm.bigdata.sql.parser;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.SequencedMap;

/**
 * A SQL statement. A query is a {@link Select}, or a {@link Query} when it has a {@code WITH} clause; {@link Explain}
 * gives a query's plans; {@link CopyTo} writes a file and {@link CopyFrom} appends one to a table; the others are DML and DDL.
 */
public sealed interface Statement {

    /**
     * The name {@code path} qualifies its columns by: its basename without the extension, so {@code data/a.csv} is
     * {@code a}. A MERGE target's and a MERGE or UPDATE ... FROM source's default name.
     *
     * @param path a file or table path
     * @return the name
     */
    static String basename(final String path) {
        final var parts = path.split("[/\\\\]", -1);
        final var name = parts[parts.length - 1];
        final var dot = name.lastIndexOf('.');
        return dot > 0 ? name.substring(0, dot) : name;
    }

    /**
     * A query with common table expressions.
     *
     * @param ctes   the {@code WITH} clause's tables, in order
     * @param select the query
     */
    record Query(List<CTE> ctes, Select select) implements Statement {

        /**
         * Checks the query and copies the tables.
         *
         * @param ctes   the tables
         * @param select the query
         */
        public Query {
            ctes = List.copyOf(ctes);
            Objects.requireNonNull(select, "select");
        }
    }

    /**
     * {@code EXPLAIN query}: the query's plans as rows, the query planned and not run.
     *
     * @param query the query explained: a SELECT, or a query with a WITH
     */
    record Explain(Statement query) implements Statement {

        /**
         * Checks the query.
         *
         * @param query the query
         */
        public Explain {
            Objects.requireNonNull(query, "query");
        }
    }

    /**
     * One table of a {@code WITH} clause.
     *
     * @param name      the table's name
     * @param columns   the column names given after the name; empty for none
     * @param select    the table's query
     * @param recursive whether the clause is {@code WITH RECURSIVE}
     */
    record CTE(String name, List<String> columns, Select select, boolean recursive) {

        /**
         * Checks the name and query, and copies the columns.
         *
         * @param name      the table's name
         * @param columns   the column names
         * @param select    the table's query
         * @param recursive whether the clause is recursive
         */
        public CTE {
            Objects.requireNonNull(name, "name");
            columns = List.copyOf(columns);
            Objects.requireNonNull(select, "select");
        }
    }

    /**
     * A {@code SELECT}, with any set operations that follow it.
     *
     * @param distinct   whether {@code SELECT DISTINCT}
     * @param items      the select list
     * @param from       the {@code FROM} tables; empty for none
     * @param where      the {@code WHERE} condition; null for none
     * @param groups     the {@code GROUP BY} expressions
     * @param having     the {@code HAVING} condition; null for none
     * @param orders     the {@code ORDER BY} items
     * @param limit      the {@code LIMIT} or {@code FETCH} count, a constant expression the planner reads; null for none
     *                   ({@code LIMIT ALL} included)
     * @param offset     the {@code OFFSET}, a constant expression; null for none
     * @param percent    whether the limit is a percentage of the rows ({@code LIMIT 40%})
     * @param operations the set operations applied to this select, left to right. An operation's select is a
     *                   select core, or a parenthesized query with its own operations, order and limit.
     *                   The planner folds them with {@code INTERSECT} binding tighter, then applies the order and limit to the
     *                   whole result.
     * @param ctes       the query's own {@code WITH} tables, in order, when it is nested (a derived table, a subquery or a
     *                   CTE body); empty for none. A statement's {@code WITH} is a {@link Query}'s.
     * @param windows    the {@code WINDOW} clause's windows, by upper-case name; empty for none
     * @param qualify    the {@code QUALIFY} condition; null for none
     * @param distinctOn the keys of {@code SELECT DISTINCT ON (k, ...)}, {@link #distinct} then true; empty
     *                   for none
     */
    record Select(boolean distinct, List<Item> items, List<Relation> from, Expression where, List<Expression> groups,
            Expression having, List<Order> orders, Expression limit, Expression offset, boolean percent,
            List<Operation> operations, List<CTE> ctes, Map<String, Expression.Window> windows,
            Expression qualify,
            List<Expression> distinctOn) implements Statement {

        /**
         * Copies the lists.
         *
         * @param distinct   whether {@code SELECT DISTINCT}
         * @param items      the select list
         * @param from       the {@code FROM} tables
         * @param where      the {@code WHERE} condition; null for none
         * @param groups     the {@code GROUP BY} expressions
         * @param having     the {@code HAVING} condition; null for none
         * @param orders     the {@code ORDER BY} items
         * @param limit      the {@code LIMIT}; null for none
         * @param offset     the {@code OFFSET}; null for none
         * @param percent    whether the limit is a percentage
         * @param operations the set operations
         * @param ctes       the query's own WITH tables
         * @param windows    the WINDOW clause's windows, by upper-case name
         * @param qualify    the QUALIFY condition; null for none
         * @param distinctOn the DISTINCT ON keys; empty for none
         */
        public Select {
            distinctOn = List.copyOf(distinctOn);
            items = List.copyOf(items);
            from = List.copyOf(from);
            groups = List.copyOf(groups);
            orders = List.copyOf(orders);
            operations = List.copyOf(operations);
            ctes = List.copyOf(ctes);
            windows = Map.copyOf(windows);
        }

        /**
         * A SELECT with no DISTINCT ON, as the planner makes one.
         *
         * @param distinct   whether {@code SELECT DISTINCT}
         * @param items      the select list
         * @param from       the {@code FROM} tables
         * @param where      the {@code WHERE} condition; null for none
         * @param groups     the {@code GROUP BY} expressions
         * @param having     the {@code HAVING} condition; null for none
         * @param orders     the {@code ORDER BY} items
         * @param limit      the {@code LIMIT}; null for none
         * @param offset     the {@code OFFSET}; null for none
         * @param percent    whether the limit is a percentage
         * @param operations the set operations
         * @param ctes       the query's own WITH tables
         * @param windows    the WINDOW clause's windows, by upper-case name
         * @param qualify    the QUALIFY condition; null for none
         */
        public Select(final boolean distinct, final List<Item> items, final List<Relation> from,
                final Expression where, final List<Expression> groups, final Expression having,
                final List<Order> orders, final Expression limit, final Expression offset, final boolean percent,
                final List<Operation> operations, final List<CTE> ctes, final Map<String, Expression.Window> windows,
                final Expression qualify) {
            this(distinct, items, from, where, groups, having, orders, limit, offset, percent, operations, ctes,
                    windows, qualify, List.of());
        }

        /**
         * This query with {@code ctes} as its WITH clause.
         *
         * @param ctes the WITH tables
         * @return the query
         */
        public Select scoped(final List<CTE> ctes) {
            return new Select(distinct, items, from, where, groups, having, orders, limit, offset, percent,
                    operations, ctes, windows, qualify, distinctOn);
        }
    }

    /**
     * One item of a select list. A star item holds {@link Expression.Star}.
     *
     * @param expression the expression
     * @param alias      the alias; null for none
     */
    record Item(Expression expression, String alias) {

        /**
         * Checks the expression.
         *
         * @param expression the expression
         * @param alias      the alias; null for none
         */
        public Item {
            Objects.requireNonNull(expression, "expression");
        }
    }

    /**
     * One {@code ORDER BY} item.
     *
     * @param expression the sort key
     * @param ascending  whether ascending
     * @param nullsFirst whether nulls sort first
     */
    record Order(Expression expression, boolean ascending, boolean nullsFirst) {

        /**
         * Checks the sort key.
         *
         * @param expression the sort key
         * @param ascending  whether ascending
         * @param nullsFirst whether nulls sort first
         */
        public Order {
            Objects.requireNonNull(expression, "expression");
        }
    }

    /**
     * A set operation and its right operand.
     *
     * @param type   the operation
     * @param select the right operand: a select core, or a parenthesized query
     * @param byName whether {@code UNION [ALL] BY NAME} matches the operands' columns by name
     */
    record Operation(Type type, Select select, boolean byName) {

        /**
         * Checks the components.
         *
         * @param type   the operation
         * @param select the right operand
         * @param byName whether the columns match by name
         */
        public Operation {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(select, "select");
        }

        /**
         * An operation matching the columns by position.
         *
         * @param type   the operation
         * @param select the right operand
         */
        public Operation(final Type type, final Select select) {
            this(type, select, false);
        }

        /**
         * The set operations.
         */
        public enum Type {
            /**
             * {@code UNION}.
             */
            UNION,
            /**
             * {@code UNION ALL}.
             */
            UNION_ALL,
            /**
             * {@code INTERSECT}.
             */
            INTERSECT,
            /**
             * {@code INTERSECT ALL}.
             */
            INTERSECT_ALL,
            /**
             * {@code EXCEPT}.
             */
            EXCEPT,
            /**
             * {@code EXCEPT ALL}.
             */
            EXCEPT_ALL
        }
    }

    /**
     * {@code INSERT INTO target [(columns)] VALUES ...} or {@code INSERT INTO target [(columns)] [WITH ...]
     * SELECT ...}.
     *
     * @param target     the quoted path of the table written, or the name of a registered table
     * @param registered whether {@code target} names a table registered with the engine
     * @param columns    the columns given; empty when the rows are positional over the whole schema
     * @param rows       the rows, each a list of expressions; empty for a query
     * @param query      the query whose rows are inserted, a {@link Select} or {@link Query}; null for VALUES
     */
    record Insert(String target, boolean registered, List<String> columns, List<List<Expression>> rows,
            Statement query) implements Statement {

        /**
         * Checks the target and copies the lists.
         *
         * @param target     the path or name of the table written
         * @param registered whether {@code target} names a registered table
         * @param columns    the columns given
         * @param rows       the rows
         * @param query      the query, or null
         */
        public Insert {
            Objects.requireNonNull(target, "target");
            columns = List.copyOf(columns);
            rows = rows.stream().map(List::copyOf).toList();
        }
    }

    /**
     * {@code UPDATE target [alias] SET ... [FROM sources] [WHERE ...]}.
     *
     * @param target      the quoted path of the table written, or the name of a registered table
     * @param registered  whether {@code target} names a table registered with the engine
     * @param alias       the target's alias; null for none
     * @param assignments the assignments, in order
     * @param from        the {@code FROM} sources, in order; empty for none
     * @param where       the condition; null for every row
     */
    record Update(String target, boolean registered, String alias, List<Assignment> assignments,
            List<Relation> from, Expression where) implements Statement {

        /**
         * Checks the target and copies the lists.
         *
         * @param target      the path or name of the table written
         * @param registered  whether {@code target} names a registered table
         * @param alias       the target's alias; null for none
         * @param assignments the assignments
         * @param from        the sources; empty for none
         * @param where       the condition; null for every row
         */
        public Update {
            Objects.requireNonNull(target, "target");
            assignments = List.copyOf(assignments);
            from = List.copyOf(from);
        }
    }

    /**
     * {@code DELETE FROM target [WHERE ...]}.
     *
     * @param target     the quoted path of the table written, or the name of a registered table
     * @param registered whether {@code target} names a table registered with the engine
     * @param where      the condition; null for every row
     */
    record Delete(String target, boolean registered, Expression where) implements Statement {

        /**
         * Checks the target.
         *
         * @param target     the path or name of the table written
         * @param registered whether {@code target} names a registered table
         * @param where      the condition; null for every row
         */
        public Delete {
            Objects.requireNonNull(target, "target");
        }
    }

    /**
     * {@code column = value} in {@code UPDATE} and {@code MERGE}.
     *
     * @param column the column set
     * @param value  the new value
     */
    record Assignment(String column, Expression value) {

        /**
         * Checks the components.
         *
         * @param column the column set
         * @param value  the new value
         */
        public Assignment {
            Objects.requireNonNull(column, "column");
            Objects.requireNonNull(value, "value");
        }
    }

    /**
     * {@code MERGE INTO}, an upsert. The subset supported is
     * {@code WHEN MATCHED [AND condition] THEN UPDATE SET * | UPDATE SET column = value, ... | DELETE} and
     * {@code WHEN NOT MATCHED THEN INSERT * | INSERT [(columns)] VALUES (values)}, each clause at most once, either
     * alone or both in either order, so no matched action is all false.
     *
     * @param target      the quoted path of the table written, or the name of a registered table
     * @param registered  whether {@code target} names a table registered with the engine
     * @param source      the source's file path; null for a subquery source
     * @param query       the source subquery; null for a file source
     * @param keys        the equi-key columns, named on the target
     * @param sourceKeys  the same keys, named on the source
     * @param updateAll   whether {@code WHEN MATCHED THEN UPDATE SET *}
     * @param delete      whether {@code WHEN MATCHED THEN DELETE}
     * @param insert      whether {@code WHEN NOT MATCHED THEN INSERT *}
     * @param assignments the {@code WHEN MATCHED THEN UPDATE SET column = value, ...} assignments, over the
     *                    target's and the source's columns
     * @param condition   the {@code WHEN MATCHED AND} condition, over the target's and the source's columns; null for
     *                    none
     * @param columns     the {@code INSERT (columns)} list; empty for none
     * @param values      the {@code INSERT ... VALUES} values, over the source's columns; null for {@code INSERT *} or no
     *                    insert
     * @param targetName  the name that qualifies the target's columns: its alias, else the path's basename
     * @param sourceName  the name that qualifies the source's columns: its alias, else a path's basename or a
     *                    table's name; null for a subquery without an alias
     */
    record Merge(String target, boolean registered, String source, Select query, List<String> keys,
            List<String> sourceKeys, boolean updateAll, boolean delete, boolean insert,
            List<Assignment> assignments,
            Expression condition, List<String> columns, List<Expression> values, String targetName,
            String sourceName) implements Statement {

        /**
         * Checks the target and names, and copies the lists.
         *
         * @param target      the path or name of the table written
         * @param registered  whether {@code target} names a registered table
         * @param source      the source's file path; null for a subquery source
         * @param query       the source subquery; null for a file source
         * @param keys        the equi-key columns on the target
         * @param sourceKeys  the keys on the source
         * @param updateAll   whether matched rows are updated from every source column
         * @param delete      whether matched rows are deleted
         * @param insert      whether unmatched source rows are inserted
         * @param assignments the matched assignments
         * @param condition   the matched condition; null for none
         * @param columns     the inserted columns; empty for none
         * @param values      the inserted values; null for none
         * @param targetName  the name that qualifies the target's columns
         * @param sourceName  the name that qualifies the source's columns; null for an unaliased subquery
         */
        public Merge {
            Objects.requireNonNull(target, "target");
            keys = List.copyOf(keys);
            sourceKeys = List.copyOf(sourceKeys);
            assignments = List.copyOf(assignments);
            columns = List.copyOf(columns);
            values = values == null ? null : List.copyOf(values);
            Objects.requireNonNull(targetName, "targetName");
        }
    }

    /**
     * {@code CREATE [OR REPLACE] VIEW [IF NOT EXISTS] name [(columns)] AS [WITH ...] select}.
     *
     * @param name        the view's name
     * @param columns     the column names given; empty for none
     * @param ctes        the body's {@code WITH} tables, in order; empty for none
     * @param select      the view's query
     * @param orReplace   whether {@code OR REPLACE}
     * @param ifNotExists whether {@code IF NOT EXISTS}
     */
    record CreateView(String name, List<String> columns, List<CTE> ctes, Select select, boolean orReplace,
            boolean ifNotExists) implements Statement {

        /**
         * Checks the name and query, and copies the lists.
         *
         * @param name        the view's name
         * @param columns     the column names
         * @param ctes        the body's tables
         * @param select      the view's query
         * @param orReplace   whether {@code OR REPLACE}
         * @param ifNotExists whether {@code IF NOT EXISTS}
         */
        public CreateView {
            Objects.requireNonNull(name, "name");
            columns = List.copyOf(columns);
            ctes = List.copyOf(ctes);
            Objects.requireNonNull(select, "select");
        }
    }

    /**
     * {@code DROP VIEW [IF EXISTS] name}.
     *
     * @param name     the view's name
     * @param ifExists whether {@code IF EXISTS}
     */
    record DropView(String name, boolean ifExists) implements Statement {

        /**
         * Checks the name.
         *
         * @param name     the view's name
         * @param ifExists whether {@code IF EXISTS}
         */
        public DropView {
            Objects.requireNonNull(name, "name");
        }
    }

    /**
     * {@code CREATE [OR REPLACE] [TEMP] TABLE [IF NOT EXISTS] name AS query} or {@code CREATE TABLE name (column type
     * [NOT NULL], ...)}. TEMP and TEMPORARY change nothing. A {@code '...'} name is the path of a Delta table to
     * create, as {@code CREATE TABLE 'path' AS query}.
     *
     * @param name        the table's name, or the path of the table to create
     * @param registered  whether {@code name} names a table of the engine's, false for a {@code '...'} path
     * @param query       the query whose result the table holds, a SELECT or a WITH query; null for a column list
     * @param columns     the columns of an empty table; empty for a query
     * @param orReplace   whether {@code OR REPLACE}
     * @param ifNotExists whether {@code IF NOT EXISTS}
     */
    record CreateTable(String name, boolean registered, Statement query, List<Definition> columns,
            boolean orReplace, boolean ifNotExists) implements Statement {

        /**
         * Checks the name and copies the columns.
         *
         * @param name        the table's name, or the path of the table to create
         * @param registered  whether {@code name} names a table of the engine's, false for a {@code '...'} path
         * @param query       the query, or null
         * @param columns     the columns
         * @param orReplace   whether {@code OR REPLACE}
         * @param ifNotExists whether {@code IF NOT EXISTS}
         */
        public CreateTable {
            Objects.requireNonNull(name, "name");
            columns = List.copyOf(columns);
        }
    }

    /**
     * {@code name type [NOT NULL]}, a column of a CREATE TABLE.
     *
     * @param name     the column's name
     * @param type     its type as written, as a CAST's is ({@code DECIMAL(5,2)})
     * @param nullable whether it takes NULL: false for {@code NOT NULL}
     */
    record Definition(String name, String type, boolean nullable) {

        /**
         * Checks the components.
         *
         * @param name     the column's name
         * @param type     its type as written
         * @param nullable whether it takes NULL
         */
        public Definition {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(type, "type");
        }
    }

    /**
     * {@code DROP TABLE [IF EXISTS] name}.
     *
     * @param name     the table's name
     * @param ifExists whether {@code IF EXISTS}
     */
    record DropTable(String name, boolean ifExists) implements Statement {

        /**
         * Checks the name.
         *
         * @param name     the table's name
         * @param ifExists whether {@code IF EXISTS}
         */
        public DropTable {
            Objects.requireNonNull(name, "name");
        }
    }

    /**
     * {@code COPY (query) TO 'file' [(options)]}, {@code COPY name TO ...} or {@code COPY 'path' TO ...}: the rows of a
     * query, a registered table or view, or a path read as {@code FROM 'path'} reads it, written to a file.
     *
     * @param query      the query copied, a {@link Select} or {@link Query}; null when {@code source} is copied
     * @param source     the name of a registered table or view, or a path; null when {@code query} is copied
     * @param registered whether {@code source} names a registered table or view
     * @param file       the path of the file written
     * @param options    the options, by upper-case name, in the order written: a literal, a bare word as a string
     *                   literal, a parenthesized list as a {@code []} call of string literals, or TRUE for an option
     *                   written alone
     */
    record CopyTo(Statement query, String source, boolean registered, String file,
            SequencedMap<String, Expression> options) implements Statement {

        /**
         * Checks that one of the query and the source is given, and copies the options.
         *
         * @param query      the query, or null
         * @param source     the table's name or the path, or null
         * @param registered whether {@code source} names a registered table or view
         * @param file       the path of the file written
         * @param options    the options, by upper-case name
         */
        public CopyTo {
            if ((query == null) == (source == null)) {
                throw new IllegalArgumentException("COPY TO copies a query or a source");
            }
            Objects.requireNonNull(file, "file");
            options = Collections.unmodifiableSequencedMap(new LinkedHashMap<>(options));
        }
    }

    /**
     * {@code COPY target [(columns)] FROM 'file' [(options)]}: the rows of a file appended to a table, as the
     * {@code INSERT INTO target [(columns)] SELECT * FROM read_<format>('file', options)} it stands for.
     *
     * @param target     the path of a lake table, or the name of a registered table
     * @param registered whether {@code target} names a registered table
     * @param columns    the target's columns the file's columns fill, by position; empty for all of them
     * @param file       the path of the file read
     * @param options    the options, by upper-case name, in the order written, as {@link CopyTo#options} holds them
     */
    record CopyFrom(String target, boolean registered, List<String> columns, String file,
            SequencedMap<String, Expression> options) implements Statement {

        /**
         * Checks the target and file, and copies the columns and options.
         *
         * @param target     the table's path or name
         * @param registered whether {@code target} names a registered table
         * @param columns    the columns filled, or empty
         * @param file       the path of the file read
         * @param options    the options, by upper-case name
         */
        public CopyFrom {
            Objects.requireNonNull(target, "target");
            Objects.requireNonNull(file, "file");
            columns = List.copyOf(columns);
            options = Collections.unmodifiableSequencedMap(new LinkedHashMap<>(options));
        }
    }

    /**
     * {@code ALTER TABLE target action}: a change to a table's columns, name or properties, run by the engine.
     *
     * @param target     the path of a lake table, or the name of a registered table
     * @param registered whether {@code target} names a registered table
     * @param action     the change
     */
    record AlterTable(String target, boolean registered, Action action) implements Statement {

        /**
         * Checks the target and the action.
         *
         * @param target     the table's path or name
         * @param registered whether {@code target} names a registered table
         * @param action     the change
         */
        public AlterTable {
            Objects.requireNonNull(target, "target");
            Objects.requireNonNull(action, "action");
        }

        /**
         * What an {@link AlterTable} changes: one record a form.
         */
        public sealed interface Action {
        }

        /**
         * {@code ADD [COLUMN] [IF NOT EXISTS] name type}: a nullable column.
         *
         * @param column      the column, nullable
         * @param ifNotExists whether {@code IF NOT EXISTS}
         */
        public record Add(Definition column, boolean ifNotExists) implements Action {

            /**
             * Checks the column.
             *
             * @param column      the column
             * @param ifNotExists whether {@code IF NOT EXISTS}
             */
            public Add {
                Objects.requireNonNull(column, "column");
            }
        }

        /**
         * {@code DROP [COLUMN] [IF EXISTS] name}.
         *
         * @param name     the column's name
         * @param ifExists whether {@code IF EXISTS}
         */
        public record Drop(String name, boolean ifExists) implements Action {

            /**
             * Checks the name.
             *
             * @param name     the column's name
             * @param ifExists whether {@code IF EXISTS}
             */
            public Drop {
                Objects.requireNonNull(name, "name");
            }
        }

        /**
         * {@code RENAME [COLUMN] old TO name}.
         *
         * @param old  the column's name
         * @param name its new name
         */
        public record RenameColumn(String old, String name) implements Action {

            /**
             * Checks the names.
             *
             * @param old  the column's name
             * @param name its new name
             */
            public RenameColumn {
                Objects.requireNonNull(old, "old");
                Objects.requireNonNull(name, "name");
            }
        }

        /**
         * {@code RENAME TO name}: the table's new name.
         *
         * @param name the new name
         */
        public record RenameTable(String name) implements Action {

            /**
             * Checks the name.
             *
             * @param name the new name
             */
            public RenameTable {
                Objects.requireNonNull(name, "name");
            }
        }

        /**
         * {@code SET TBLPROPERTIES ('key' = 'value', ...)}, Spark's clause.
         *
         * @param properties the properties, in the order written
         */
        public record Set(SequencedMap<String, String> properties) implements Action {

            /**
             * Copies the properties.
             *
             * @param properties the properties
             */
            public Set {
                properties = Collections.unmodifiableSequencedMap(new LinkedHashMap<>(properties));
            }
        }

        /**
         * {@code UNSET TBLPROPERTIES [IF EXISTS] ('key', ...)}, Spark's clause.
         *
         * @param keys     the keys, in the order written
         * @param ifExists whether {@code IF EXISTS}
         */
        public record Unset(List<String> keys, boolean ifExists) implements Action {

            /**
             * Copies the keys.
             *
             * @param keys     the keys
             * @param ifExists whether {@code IF EXISTS}
             */
            public Unset {
                keys = List.copyOf(keys);
            }
        }
    }

    /**
     * {@code BEGIN [TRANSACTION]} or {@code START TRANSACTION}: starts a session's transaction.
     */
    record Begin() implements Statement {
    }

    /**
     * {@code COMMIT [TRANSACTION]} or {@code END [TRANSACTION]}: commits a session's transaction.
     */
    record Commit() implements Statement {
    }

    /**
     * {@code ROLLBACK [TRANSACTION]} or {@code ABORT}: discards a session's transaction.
     */
    record Rollback() implements Statement {
    }
}
