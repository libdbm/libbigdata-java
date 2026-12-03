package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * The one CSV pipeline: records as tables of up to {@code size} rows. Every read path feeds it, so they agree on the
 * header, inference and values. The schema is fixed from the explicit schema or a leading sample before the first
 * batch, and stays the same in every batch; the sample reads on past {@link CSVOptions#sample} while a column has no
 * non-empty value, up to {@link CSVOptions#limit}. When no row comes out (a header-only file, or a filter matching
 * nothing), one empty table still carries the schema. A failure is the last element.
 */
final class Batches implements Iterator<Result<Table, ErrorDetails>> {

    private final CSVOptions options;
    private final Records records;
    private final Parser parser;
    private final int size;
    private final RowFilter filter;
    private final List<String> projection;
    private final Integer cap;
    private final List<String> sample = new ArrayList<>();
    private boolean started;
    private boolean done;
    private Result<Table, ErrorDetails> next;
    private int cursor;
    private List<String> headers;
    private Schema schema;
    private int[] selected;
    private int[] slots;
    private HashMap<String, Filtered> matched;
    private long emitted;

    Batches(final CSVOptions options, final Records records, final Parser parser, final int size,
            final RowFilter filter, final List<String> projection, final Integer limit) {
        this.options = options;
        this.records = records;
        this.parser = parser;
        this.size = size;
        this.filter = filter;
        this.projection = projection;
        final var rows = options.maxRows();
        this.cap = rows == null ? limit : limit == null ? Integer.valueOf((int) Math.min(rows, Integer.MAX_VALUE))
                : Integer.valueOf((int) Math.min(limit, rows));
    }

    private static void see(final List<String> row, final Set<Integer> empty) {
        empty.removeIf(index -> index < row.size() && row.get(index) != null && !row.get(index).isEmpty());
    }

    @Override
    public boolean hasNext() {
        if (next == null && !done) {
            if (!started) {
                started = true;
                final var ready = start();
                if (ready != null) {
                    finish(ready.ok() ? null : ready.cast());
                    return next != null;
                }
            }
            if (!done) {
                next = batch();
                if (next == null || !next.ok()) {
                    done = true;
                }
            }
        }
        return next != null;
    }

    @Override
    public Result<Table, ErrorDetails> next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        final var batch = next;
        next = null;
        return batch;
    }

    private void finish(final Result<Table, ErrorDetails> last) {
        next = last;
        done = true;
    }

    /**
     * The next record, from the sample first; null at the end.
     */
    private Result<String, ErrorDetails> record() {
        if (cursor < sample.size()) {
            return Result.ok(sample.get(cursor++));
        }
        return records.hasNext() ? records.next() : null;
    }

    /**
     * Reads the preamble, header and sample, and fixes the schema.
     *
     * @return null to go on to the batches, Ok to end with no batches, or the failure
     */
    private Result<Void, ErrorDetails> start() {
        for (var i = 0; i < options.skipRows(); i++) {
            if (!records.hasNext()) {
                return Result.ok(null);
            }
            final var skipped = records.next();
            if (!skipped.ok()) {
                return skipped.cast();
            }
        }
        if (options.schema() != null) {
            headers = options.schema().fields().stream().map(Field::name).toList();
            if (options.header() && records.hasNext()) {
                final var header = records.next();
                if (!header.ok()) {
                    return header.cast();
                }
            }
        } else if (options.header()) {
            List<String> row = null;
            while (row == null) {
                if (!records.hasNext()) {
                    return Result.ok(null);
                }
                final var record = records.next();
                if (!(record instanceof Ok<String, ErrorDetails>(var text))) {
                    return record.cast();
                }
                final var parsed = parser.parse(text);
                if (!(parsed instanceof Ok<List<String>, ErrorDetails>(var fields))) {
                    return parsed.cast();
                }
                row = fields;
            }
            final var names = new ArrayList<String>(row.size());
            for (var i = 0; i < row.size(); i++) {
                final var cell = row.get(i);
                names.add(cell == null || cell.isEmpty() ? "column" + i : cell);
            }
            // A repeated name is renamed a_1 as DuckDB renames it.
            headers = Schema.deduplicate(names);
        } else {
            headers = List.of();
        }
        while (sample.size() < options.sample() && records.hasNext()) {
            final var record = records.next();
            if (!(record instanceof Ok<String, ErrorDetails>(var text))) {
                return record.cast();
            }
            sample.add(text);
        }
        final var rows = new ArrayList<List<String>>();
        for (final var record : sample) {
            final var parsed = parser.parse(record);
            if (!(parsed instanceof Ok<List<String>, ErrorDetails>(var fields))) {
                return parsed.cast();
            }
            if (fields != null) {
                rows.add(fields);
            }
        }
        if (headers.isEmpty()) {
            if (rows.isEmpty()) {
                return Result.ok(null);
            }
            final var width = rows.getFirst().size();
            final var names = options.names();
            if (names != null) {
                if (names.size() != width) {
                    return Result.fail(Kind.INVALID, "columnNames has " + names.size()
                            + " entries but the CSV has " + width + " columns");
                }
                headers = List.copyOf(names);
            } else {
                final var generated = new ArrayList<String>(width);
                for (var i = 0; i < width; i++) {
                    generated.add("column" + i);
                }
                headers = generated;
            }
        }
        if (options.schema() == null && options.infer()) {
            final var failure = extend(rows);
            if (failure != null) {
                return failure;
            }
        }
        if (filter != null) {
            final var columns = List.copyOf(filter.columns());
            final var indices = new int[columns.size()];
            for (var i = 0; i < indices.length; i++) {
                final var column = columns.get(i);
                indices[i] = headers.indexOf(column);
                if (indices[i] < 0) {
                    return Result.fail(Kind.INVALID, "CSV filter references unknown column \"" + column
                            + "\" (the file has: " + String.join(", ", headers) + ")");
                }
            }
            // Each filtered column's type, whether or not it is selected, as the selected columns are typed.
            final var types = fields(columns, indices, rows);
            matched = new HashMap<>();
            for (var i = 0; i < indices.length; i++) {
                matched.put(columns.get(i), new Filtered(indices[i], types.get(i).type()));
            }
        }
        final List<String> names;
        if (projection == null) {
            names = headers;
            selected = new int[headers.size()];
            for (var i = 0; i < selected.length; i++) {
                selected[i] = i;
            }
        } else {
            final var missing = projection.stream().filter(name -> !headers.contains(name)).toList();
            if (!missing.isEmpty()) {
                return Result.fail(Kind.INVALID, "Unknown column(s) in selection: " + String.join(", ", missing));
            }
            names = projection;
            selected = projection.stream().mapToInt(headers::indexOf).toArray();
        }
        final var built = Schema.of(fields(names, selected, rows));
        if (!(built instanceof Ok<Schema, ErrorDetails>(var value))) {
            return Result.fail(Kind.CORRUPT, built.error().message());
        }
        schema = value;
        var width = 0;
        for (final var index : selected) {
            width = Math.max(width, index + 1);
        }
        slots = new int[width];
        Arrays.fill(slots, -1);
        for (var j = 0; j < selected.length; j++) {
            slots[selected[j]] = j;
        }
        return null;
    }

    /**
     * Reads on past the sample while a column has no non-empty value in it, up to the options' limit: such a column
     * would otherwise be a string, though its values further on are numbers. The records read join the sample, which
     * feeds the first batch, and their parsed rows join {@code rows}.
     *
     * @return the failure reading or parsing a record, or null
     */
    private Result<Void, ErrorDetails> extend(final List<List<String>> rows) {
        final var empty = new HashSet<Integer>();
        for (var i = 0; i < headers.size(); i++) {
            empty.add(i);
        }
        rows.forEach(row -> see(row, empty));
        while (!empty.isEmpty() && sample.size() < options.limit() && records.hasNext()) {
            final var record = records.next();
            if (!(record instanceof Ok<String, ErrorDetails>(var text))) {
                return record.cast();
            }
            sample.add(text);
            final var parsed = parser.parse(text);
            if (!(parsed instanceof Ok<List<String>, ErrorDetails>(var fields))) {
                return parsed.cast();
            }
            if (fields != null) {
                rows.add(fields);
                see(fields, empty);
            }
        }
        return null;
    }

    /**
     * The fields of the columns at {@code indices}: the explicit schema's, or inferred from the sample rows.
     */
    private List<Field> fields(final List<String> names, final int[] indices, final List<List<String>> rows) {
        if (options.schema() == null) {
            return Inference.fields(names, indices, rows, options);
        }
        final var fields = new ArrayList<Field>(indices.length);
        for (final var index : indices) {
            fields.add(options.schema().fields().get(index));
        }
        return fields;
    }

    private Result<Table, ErrorDetails> batch() {
        final var failure = new Cells.Failure();
        final var builders = new Cells.Builder[schema.fields().size()];
        for (var i = 0; i < builders.length; i++) {
            builders[i] = Cells.of(schema.fields().get(i), options, failure);
        }
        var count = 0;
        var end = false;
        while (count < size) {
            if (cap != null && emitted >= cap) {
                end = true;
                break;
            }
            final var record = record();
            if (record == null) {
                end = true;
                break;
            }
            if (!(record instanceof Ok<String, ErrorDetails>(var text))) {
                return record.cast();
            }
            final var pushed = push(text, builders);
            if (!(pushed instanceof Ok<Boolean, ErrorDetails>(var added))) {
                return pushed.cast();
            }
            if (failure.get() != null) {
                return Result.err(failure.get());
            }
            if (added) {
                count++;
                emitted++;
            }
        }
        if (end) {
            done = true;
        }
        if (count == 0 && !(end && emitted == 0)) {
            return null;
        }
        final var columns = new ArrayList<Column>(builders.length);
        for (final var builder : builders) {
            final var built = builder.build();
            if (!(built instanceof Ok<Column, ErrorDetails>(var column))) {
                return built.cast();
            }
            columns.add(column);
        }
        return Table.of("csv_data", columns, schema);
    }

    /**
     * Parses one record into the builders: true when it added a row, false for a blank, comment or unmatched one.
     */
    private Result<Boolean, ErrorDetails> push(final String line, final Cells.Builder[] builders) {
        if (line.isEmpty()) {
            // In a one-column file a blank line is a NULL, as DuckDB reads it and as the writer writes one.
            if (options.skipBlank() && headers.size() != 1) {
                return Result.ok(false);
            }
            for (final var builder : builders) {
                builder.add(null);
            }
            return Result.ok(true);
        }
        if (options.comment() != null && line.startsWith(options.comment())) {
            return Result.ok(false);
        }
        final var expected = headers.size();
        if (matched == null && line.indexOf(parser.quote()) < 0) {
            return width(parser.split(line, builders, slots), expected, line);
        }
        final var parsed = parser.parse(line);
        if (!(parsed instanceof Ok<List<String>, ErrorDetails>(var row))) {
            return parsed.cast();
        }
        if (row == null) {
            return Result.ok(false);
        }
        if (matched != null) {
            final var values = new HashMap<String, Object>();
            matched.forEach((column, filtered) -> values.put(column,
                    typed(filtered.index() < row.size() ? row.get(filtered.index()) : null, filtered.type())));
            if (!filter.matches(values)) {
                return Result.ok(false);
            }
        }
        final var checked = width(row.size(), expected, line);
        if (!checked.ok()) {
            return checked;
        }
        for (var j = 0; j < selected.length; j++) {
            final var index = selected[j];
            builders[j].add(index < row.size() ? row.get(index) : null);
        }
        return Result.ok(true);
    }

    /**
     * {@code cell} as its column reads it: a number of a numeric column after the locale's separators are normalized
     * ({@code 1.234} is 1234 with {@code .} thousands), null when it does not read as one, so it matches no
     * comparison; any other column's text as written.
     */
    private Object typed(final String cell, final DataType type) {
        if (cell == null || !type.numeric()) {
            return cell;
        }
        final var text = Cells.normalize(cell, options);
        final var integer = Conversions.integral(text);
        if (integer.isPresent()) {
            return integer.get();
        }
        return Conversions.floating(text).orElse(null);
    }

    private Result<Boolean, ErrorDetails> width(final int actual, final int expected, final String line) {
        // As the quoted path's parse refuses it, a ragged row included.
        if (actual > options.maxColumns()) {
            return Result.fail(Kind.LIMIT, "CSV record has more than the " + options.maxColumns()
                    + " fields CSVOptions.maxColumns allows");
        }
        if (!options.ragged() && expected > 0 && actual != expected) {
            return Result.fail(Kind.CORRUPT, "CSV row has " + actual + " fields, expected " + expected
                    + " (set ragged: true to permit ragged rows): " + line);
        }
        return Result.ok(true);
    }

    /**
     * A column the filter reads: its index in a row and the type its cells are read as.
     */
    private record Filtered(int index, DataType type) {
    }
}
