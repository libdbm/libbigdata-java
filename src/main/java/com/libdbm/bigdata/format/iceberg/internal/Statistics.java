package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Stats;
import com.libdbm.bigdata.format.parquet.ParquetFile;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * The per-column statistics of one data file, accumulated across batches so a streamed write need not hold the
 * file, over the shared {@link Stats}, and the manifest list's partition summary. Only top-level primitive columns with
 * a field id are described, by that id (Iceberg's map form): the value count (NULL and NaN included), the NULL count,
 * the NaN count of a float column, and the lower and upper bounds in Iceberg's single-value binary form
 * ({@link Stats#bound}), a string ordered by code point and {@linkplain #truncated truncated} as the spec's default
 * metrics mode writes it, an infinity kept, NaN never a bound. Leaving out a nested column's is spec-legal. Date, time,
 * timestamp, decimal, binary and boolean columns have bounds too. A column marked {@link ParquetWriter#UUID} (an
 * Iceberg {@code uuid}) has its values' 16 bytes as its bounds, the Iceberg spec's form.
 */
public final class Statistics {

    private final Schema schema;
    private final Map<String, Stats> stats = new LinkedHashMap<>();

    /**
     * Statistics of no rows of a file written with {@code schema}.
     *
     * @param schema the data file's schema, each field carrying its id
     */
    public Statistics(final Schema schema) {
        this.schema = schema;
    }

    /**
     * The 16 bytes of each UUID in {@code column}, of a UUID field or a field marked {@link ParquetWriter#UUID}, its
     * values UUIDs or their text: the form its bounds take, ordered as unsigned bytes.
     *
     * @throws Malformed INVALID for a value that is not a UUID, naming the column
     */
    private static Column bytes(final Column column, final Field field) {
        final var values = new ArrayList<Object>(column.size());
        for (var i = 0; i < column.size(); i++) {
            final var value = column.value(i);
            final var bytes = switch (value) {
                case UUID uuid -> Conversions.bytes(uuid);
                case String text -> Conversions.uuid(text).map(Conversions::bytes).orElse(null);
                case null, default -> null;
            };
            if (value != null && bytes == null) {
                throw new Malformed(new ErrorDetails(Kind.INVALID, "Iceberg uuid column " + field.name() + " holds \""
                        + value + "\", which is not a UUID"));
            }
            values.add(bytes);
        }
        return Malformed.unwrap(Columns.values(column.name(), DataType.BINARY, values));
    }

    private static boolean nested(final DataType type) {
        return type == DataType.STRUCT || type == DataType.LIST || type == DataType.MAP;
    }

    /**
     * The lower and upper bounds of a string column whose least value is {@code low} and greatest {@code high}, as
     * the Iceberg spec's default metrics mode ({@code truncate(16)}) writes them. Each is
     * its first 16 code points, the upper one with its last code point raised so it stays above every value it
     * bounds. The highest code point cannot be raised, so the one before it is, skipping the surrogate range; when
     * none can be, there is no upper bound.
     *
     * @param low  the least value
     * @param high the greatest value
     * @return the bounds
     */
    public static Range truncated(final String low, final String high) {
        final var width = 16;
        final var lower = low.codePointCount(0, low.length()) > width ? low.substring(0, low.offsetByCodePoints(0,
                width)) : low;
        final var points = high.codePoints().toArray();
        if (points.length <= width) {
            return new Range(lower, high);
        }
        for (var i = width - 1; i >= 0; i--) {
            var next = points[i] + 1;
            if (next >= 0xD800 && next <= 0xDFFF) {
                next = 0xE000;
            }
            if (next <= Character.MAX_CODE_POINT) {
                final var raised = Arrays.copyOf(points, i + 1);
                raised[i] = next;
                return new Range(lower, new String(raised, 0, raised.length));
            }
        }
        return new Range(lower, null);
    }

    private static <V> Map<Integer, V> empty(final Map<Integer, V> map) {
        return map.isEmpty() ? null : map;
    }

    /**
     * The manifest list's summary of the partition field {@code field} over the partition {@code values} of a
     * manifest's files: {@link #summary(DataType, List)} of its type, or, for a {@code uuid} field, of its values'
     * 16 bytes, the Iceberg spec's form of a uuid's bounds.
     *
     * @param field  the partition field
     * @param values each file's value, in core's form (a uuid's a UUID)
     * @return the summary
     * @throws Malformed INVALID for a value not of the field's type
     */
    public static Plan.Summary summary(final Specs.Partition field, final List<Object> values) {
        if (!field.uuid()) {
            return summary(field.type(), values);
        }
        final var bytes = new ArrayList<Object>(values.size());
        for (final var value : values) {
            bytes.add(value instanceof UUID uuid ? Conversions.bytes(uuid) : value);
        }
        return summary(DataType.BINARY, bytes);
    }

    /**
     * The manifest list's summary of one partition field of {@code type} over the partition {@code values} of a
     * manifest's files: whether any is NULL, whether any is NaN (null for a type that is
     * not a float), and the lower and upper bounds in Iceberg's single-value form.
     *
     * @param type   the partition field's type (its transform's result type)
     * @param values each file's value, in core's form
     * @return the summary
     * @throws Malformed INVALID for a value not of {@code type}
     */
    public static Plan.Summary summary(final DataType type, final List<Object> values) {
        final var found = Stats.EMPTY.add(Malformed.unwrap(Columns.values("p", type, values)));
        return new Plan.Summary(found.nulls() > 0, type.floating() ? found.nans() > 0 : null,
                found.min() == null ? null : Stats.bound(found.min(), type),
                found.max() == null ? null : Stats.bound(found.max(), type));
    }

    /**
     * Folds in the rows of {@code table}.
     *
     * @param table a batch of the file's rows, in its schema
     * @return these statistics
     */
    public Statistics add(final Table table) {
        for (final var column : table.columns()) {
            final var field = schema.field(column.name()).orElse(null);
            if (field == null || field.id() == null || nested(field.type()) || !field.children().isEmpty()) {
                continue;
            }
            final var stored = Converter.uuid(field) ? bytes(column, field) : column;
            stats.put(column.name(), stats.getOrDefault(column.name(), Stats.EMPTY).add(stored));
        }
        return this;
    }

    /**
     * The counts and bounds of the rows added, columns in the order first seen.
     *
     * @return the counts and bounds
     */
    public Counts counts() {
        final var values = new LinkedHashMap<Integer, Long>();
        final var nulls = new LinkedHashMap<Integer, Long>();
        final var nans = new LinkedHashMap<Integer, Long>();
        final var lower = new LinkedHashMap<Integer, byte[]>();
        final var upper = new LinkedHashMap<Integer, byte[]>();
        stats.forEach((name, found) -> {
            final var field = schema.field(name).orElseThrow();
            final var id = field.id();
            // A uuid's bounds are its 16 bytes, as the Iceberg spec writes them.
            final var type = Converter.uuid(field) ? DataType.BINARY : field.type();
            values.put(id, found.count());
            nulls.put(id, found.nulls());
            if (type.floating()) {
                nans.put(id, found.nans());
            }
            bounds(lower, upper, id, found.min(), found.max(), type);
        });
        return new Counts(empty(values), empty(nulls), empty(nans), empty(lower), empty(upper));
    }

    /**
     * Puts the bounds {@code least} and {@code most} of the column {@code id} of {@code type} in Iceberg's
     * single-value form, a string's truncated as {@link #truncated} gives them; a null one is left out.
     */
    private static void bounds(final Map<Integer, byte[]> lower, final Map<Integer, byte[]> upper, final int id,
            final Object least, final Object most, final DataType type) {
        var low = least;
        var high = most;
        if (type == DataType.STRING && low instanceof String first && high instanceof String last) {
            final var range = truncated(first, last);
            low = range.lower();
            high = range.upper();
        }
        final var start = low == null ? null : Stats.bound(low, type);
        if (start != null) {
            lower.put(id, start);
        }
        final var end = high == null ? null : Stats.bound(high, type);
        if (end != null) {
            upper.put(id, end);
        }
    }

    /**
     * The counts and bounds of a Parquet file of {@code schema} from its row groups' statistics, as {@link #counts}
     * gives them for the rows written here: each top-level column that is not nested, by its field id. A value
     * count is the column's rows. A NULL or NaN count is the sum over the groups, left out when a group lacks it. The
     * bounds are the least and greatest of the groups' bounds, left out when a group holding a value lacks them;
     * a uuid's are its 16 bytes.
     *
     * @param schema the file's schema, each field carrying the table's id for it
     * @param groups the file's row groups
     * @return the counts and bounds
     * @throws Malformed INVALID for a bound not of its column's type
     */
    public static Counts of(final Schema schema, final List<ParquetFile.Group> groups) {
        final var values = new LinkedHashMap<Integer, Long>();
        final var nulls = new LinkedHashMap<Integer, Long>();
        final var nans = new LinkedHashMap<Integer, Long>();
        final var lower = new LinkedHashMap<Integer, byte[]>();
        final var upper = new LinkedHashMap<Integer, byte[]>();
        for (final var field : schema.fields()) {
            if (field.id() == null || nested(field.type()) || !field.children().isEmpty()) {
                continue;
            }
            final var id = field.id();
            final var uuid = Converter.uuid(field);
            final var type = uuid ? DataType.BINARY : field.type();
            var rows = 0L;
            Long nulled = 0L;
            Long nan = type.floating() ? 0L : null;
            var bounded = true;
            final var ends = new ArrayList<Object>();
            for (final var group : groups) {
                rows += group.rows();
                final var found = group.bounds().get(field.name());
                if (found == null || !found.stats()) {
                    nulled = null;
                    nan = null;
                    bounded = false;
                    continue;
                }
                nulled = nulled == null || found.nulls() == null ? null : nulled + found.nulls();
                nan = nan == null || found.nans() == null ? null : nan + found.nans();
                if (found.min() == null || found.max() == null) {
                    // A group of only NULLs has no bounds; any other has unknown ones.
                    bounded &= found.nulls() != null && found.nulls() == found.rows();
                    continue;
                }
                ends.add(uuid ? stored(found.min()) : found.min());
                ends.add(uuid ? stored(found.max()) : found.max());
            }
            values.put(id, rows);
            if (nulled != null) {
                nulls.put(id, nulled);
            }
            if (nan != null) {
                nans.put(id, nan);
            }
            if (bounded && !ends.isEmpty()) {
                final var found = Stats.EMPTY.add(Malformed.unwrap(Columns.values(field.name(), type, ends)));
                bounds(lower, upper, id, found.min(), found.max(), type);
            }
        }
        return new Counts(empty(values), empty(nulls), empty(nans), empty(lower), empty(upper));
    }

    /**
     * The 16 bytes of a uuid bound, a {@link UUID} as Parquet's bounds give it.
     */
    private static Object stored(final Object value) {
        return value instanceof UUID uuid ? Conversions.bytes(uuid) : value;
    }

    /**
     * The counts and bounds of a data file, each map by field id, or null when it has no entry.
     *
     * @param values the value counts
     * @param nulls  the NULL counts
     * @param nans   the NaN counts of the float columns
     * @param lower  the lower bounds
     * @param upper  the upper bounds
     */
    public record Counts(Map<Integer, Long> values, Map<Integer, Long> nulls, Map<Integer, Long> nans,
            Map<Integer, byte[]> lower, Map<Integer, byte[]> upper) {
    }

    /**
     * The lower and upper bounds of a string column.
     *
     * @param lower the lower bound
     * @param upper the upper bound, or null when there is none
     */
    public record Range(String lower, String upper) {
    }
}
