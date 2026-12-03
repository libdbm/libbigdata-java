package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.internal.schema.Layout;
import com.libdbm.bigdata.format.parquet.internal.schema.Levels;
import com.libdbm.bigdata.format.parquet.internal.schema.Tree;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.storage.Input;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Reads one row group, page by page through a lockstep cursor over its columns
 * ({@link #cursor}), or a window of records at a time from each leaf for {@link Dremel} ({@link #feeds}). Each call
 * stands alone, holding nothing but the file, so row groups can be decoded independently of each other. Every
 * failure is {@link Malformed}.
 */
public final class Groups {

    private Groups() {
    }

    /**
     * The columns of {@code group}, one per typed element of {@code schema}, in schema order, named by their dotted
     * paths so nested leaves do not collide. Throws {@link Malformed} when the group has fewer chunks than the schema
     * has columns.
     *
     * @param schema the flattened schema, root first
     * @param group  the row group
     * @param layout the schema's layout
     * @return the columns
     */
    public static List<Info> columns(final List<SchemaElement> schema, final RowGroup group, final Layout layout) {
        final var infos = new ArrayList<Info>();
        final var paths = layout.paths();
        var chunk = 0;
        for (var i = 0; i < schema.size(); i++) {
            final var element = schema.get(i);
            if (element.type() == null) {
                continue;
            }
            if (chunk >= group.columns().size()) {
                throw Malformed.corrupt("Column chunk index out of bounds");
            }
            final var name = chunk < paths.size() ? paths.get(chunk) : element.name();
            infos.add(new Info(name, element, group.columns().get(chunk), i));
            chunk++;
        }
        return infos;
    }

    /**
     * The levels of the column at element {@code index}; CORRUPT for an element the schema tree has no node at.
     */
    private static Levels levels(final Layout layout, final int index) {
        final var levels = layout.levels().get(index);
        if (levels == null) {
            throw Malformed.corrupt("Column not found at index " + index);
        }
        return levels;
    }

    /**
     * A row group whose columns hold more rows than it declares.
     */
    private static Malformed more(final long rows) {
        return Malformed.corrupt("Parquet row group declares " + rows + " rows but its columns hold more");
    }

    /**
     * A row group with a column holding other than its rows.
     */
    private static Malformed holds(final long rows, final String name, final String count) {
        return Malformed.corrupt("Parquet row group declares " + rows + " rows but column " + name + " holds " + count);
    }

    /**
     * A row group whose columns end before its declared rows.
     */
    private static Malformed truncated(final long emitted, final long rows) {
        return Malformed.corrupt("Parquet row group truncated: " + emitted + " of " + rows + " rows");
    }

    /**
     * The selected leaves of {@code group}, each pulled a window at a time for {@link Dremel#assemble}, by dotted
     * path.
     *
     * @param input    the file
     * @param schema   the flattened schema, root first
     * @param group    the row group
     * @param layout   the schema's layout
     * @param selected the dotted paths of the columns to read
     * @param options  how pages are read
     * @param budget   the bytes the read's whole-chunk buffers may hold at once
     * @return the leaves by path, in schema order
     */
    static Map<String, Feed> feeds(final Input input, final List<SchemaElement> schema, final RowGroup group,
            final Layout layout, final Set<String> selected, final ParquetOptions options, final Budget budget) {
        final var out = new LinkedHashMap<String, Feed>();
        final var columns = columns(schema, group, layout).stream()
                .filter(column -> selected.contains(column.name())).toList();
        final var source = Blocks.of(input, columns.stream().map(column -> column.chunk().metadata()).toList(),
                options, budget);
        for (final var column : columns) {
            out.put(column.name(), new Feed(new Columns(source, column.chunk().metadata(), column.element(),
                    levels(layout, column.index()), Tree.name(column.name()), options, budget)));
        }
        return out;
    }

    /**
     * A page-bounded cursor over the selected columns of {@code group}.
     *
     * @param input    the file
     * @param schema   the flattened schema, root first
     * @param group    the row group
     * @param layout   the schema's layout
     * @param selected the names of the columns to read, or null for all
     * @param options  how pages are read
     * @param budget   the bytes the read's whole-chunk buffers may hold at once
     * @return the cursor, before its first row
     */
    public static Rows cursor(final Input input, final List<SchemaElement> schema, final RowGroup group,
            final Layout layout, final List<String> selected, final ParquetOptions options, final Budget budget) {
        return cursor(input, schema, group, layout, selected, options, budget, null);
    }

    /**
     * As {@link #cursor(Input, List, RowGroup, Layout, List, ParquetOptions, Budget)}, yielding only the rows a page
     * index keeps: each column passes over the pages {@code pruned} skips and drops the rows of the pages it reads
     * that are not kept. Each batch is rows contiguous in the group.
     *
     * @param input    the file
     * @param schema   the flattened schema, root first
     * @param group    the row group
     * @param layout   the schema's layout
     * @param selected the names of the columns to read, or null for all
     * @param options  how pages are read
     * @param budget   the bytes the read's whole-chunk buffers may hold at once
     * @param pruned   what the page indexes leave of the group, or null for every row
     * @return the cursor, before its first row
     */
    static Rows cursor(final Input input, final List<SchemaElement> schema, final RowGroup group,
            final Layout layout, final List<String> selected, final ParquetOptions options, final Budget budget,
            final Pruned pruned) {
        final var cursors = new ArrayList<Cursor>();
        final var kept = columns(schema, group, layout).stream()
                .filter(column -> selected == null || selected.contains(column.name())).toList();
        final var source = Blocks.of(input, kept.stream().map(column -> column.chunk().metadata()).toList(),
                options, budget);
        for (final var column : kept) {
            final var name = column.name();
            final var columns = pruned == null ? new Columns(source, column.chunk().metadata(), column.element(),
                    levels(layout, column.index()), Tree.name(name), options, budget)
                    : new Columns(source, column.chunk().metadata(), column.element(), levels(layout, column.index()),
                            Tree.name(name), options, budget, pruned.skipped().get(name));
            cursors.add(pruned == null ? new Cursor(columns)
                    : new Cursor(columns, pruned.kept(), pruned.pages().get(name)));
        }
        return new Rows(cursors, group.rows(), options.tolerate(), pruned == null ? null : pruned.kept());
    }

    /**
     * A column of a row group.
     *
     * @param name    the column's dotted path
     * @param element the column's schema element
     * @param chunk   the column's chunk in the row group
     * @param index   the element's position in the flattened schema
     */
    public record Info(String name, SchemaElement element, ColumnChunk chunk, int index) {
    }

    /**
     * A lockstep cursor over a row group's column cursors, keeping them row-aligned.
     */
    public static final class Rows {

        private final List<Cursor> columns;
        private final long rows;
        private final boolean tolerant;
        // The group's rows.
        private final long declared;
        // The rows kept, or null for every row; the kept range the next row is in, and that row.
        private final Ranges kept;
        private long emitted;
        private int range;
        private long row;

        private Rows(final List<Cursor> columns, final long rows, final boolean tolerant, final Ranges kept) {
            this.columns = List.copyOf(columns);
            this.rows = kept == null ? rows : kept.count();
            this.declared = rows;
            this.tolerant = tolerant;
            this.kept = kept;
            this.row = kept == null || kept.starts().length == 0 ? 0 : kept.starts()[0];
        }

        /**
         * The row of the group the next batch starts at: every batch is rows contiguous in the group.
         *
         * @return the row
         */
        public long row() {
            return kept == null ? emitted : row;
        }

        /**
         * The next rows, at most {@code size}, of every column. A group whose
         * columns end before its declared row count is truncated: CORRUPT, or in tolerant mode each column's own
         * remaining values, then nulls. Outside tolerant mode, columns holding more rows than declared, a column with
         * rows past its siblings, and a flat chunk declaring other than the group's rows are CORRUPT too.
         *
         * @param size the most rows to take, at least 1
         * @return the columns by name, in schema order, or null when the group is exhausted; with no columns
         * selected, an empty map for each batch of the group's rows
         * @throws IllegalArgumentException for a size below 1, a programming error
         */
        public Map<String, Column> next(final int size) {
            if (size < 1) {
                throw new IllegalArgumentException("The batch size must be at least 1: " + size);
            }
            if (columns.isEmpty()) {
                // No columns selected (a count): still one empty map per batch of the group's rows.
                if (emitted >= rows) {
                    return null;
                }
                emitted += Math.min(rows - emitted, size);
                return Map.of();
            }
            for (final var column : columns) {
                column.fill(size);
            }
            var ready = -1;
            for (final var column : columns) {
                final var count = column.ready();
                if (ready < 0 || count < ready) {
                    ready = count;
                }
            }
            final var out = new LinkedHashMap<String, Column>();
            if (ready <= 0) {
                if (!tolerant) {
                    // A column with rows left past its siblings, or a flat chunk whose metadata declares other than
                    // the group's rows, is corrupt.
                    for (final var column : columns) {
                        if (column.ready() > 0 || column.flat() && column.declared() != declared) {
                            throw holds(declared, column.name(), column.flat() ? String.valueOf(column.declared())
                                    : "others");
                        }
                    }
                }
                if (emitted >= rows) {
                    return null;
                }
                // Fewer rows than declared: a truncated file, or in tolerant mode each column padded to the count,
                // so a batch read reports the row count an eager read does.
                if (!tolerant) {
                    throw truncated(emitted, rows);
                }
                final var take = (int) Math.min(rows - emitted, size);
                emitted += take;
                for (final var column : columns) {
                    out.put(column.name(), column.pad(take));
                }
                return out;
            }
            // A batch ends where its kept range does, so its rows are contiguous in the group.
            final var take = kept == null ? Math.min(ready, size)
                    : (int) Math.min(Math.min(ready, size), kept.ends()[range] - row);
            if (emitted + take > rows && !tolerant) {
                throw more(rows);
            }
            if (kept != null) {
                row += take;
                if (row == kept.ends()[range] && ++range < kept.starts().length) {
                    row = kept.starts()[range];
                }
            }
            for (final var column : columns) {
                out.put(column.name(), column.take(take));
            }
            emitted += take;
            return out;
        }

        /**
         * Gives back the buffers of the chunks read whole and not read to their end: {@link Pages#close}.
         */
        void close() {
            for (final var column : columns) {
                column.close();
            }
        }
    }
}
