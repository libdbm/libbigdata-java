package com.libdbm.bigdata.format.avro.internal;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.avro.internal.Type.Array;
import com.libdbm.bigdata.format.avro.internal.Type.Enumeration;
import com.libdbm.bigdata.format.avro.internal.Type.Fixed;
import com.libdbm.bigdata.format.avro.internal.Type.Mapping;
import com.libdbm.bigdata.format.avro.internal.Type.Member;
import com.libdbm.bigdata.format.avro.internal.Type.Primitive;
import com.libdbm.bigdata.format.avro.internal.Type.Reference;
import com.libdbm.bigdata.format.avro.internal.Type.Struct;
import com.libdbm.bigdata.format.avro.internal.Type.Union;
import com.libdbm.bigdata.util.JSON;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The mapping of an Avro schema and its records to core tables, after DuckDB's {@code read_avro}: the fields of the
 * root record are the columns. Each Avro type maps to one core type: boolean to BOOLEAN, int and long to INT32 and
 * INT64, float and double to FLOAT32 and FLOAT64, bytes and fixed to BINARY, string, enum and uuid to STRING, date
 * to DATE, the timestamps to TIMESTAMP, the times to TIME, a decimal on bytes or fixed to DECIMAL with its precision
 * and scale, array, map and record to LIST, MAP and STRUCT with their children, and null to NULL. A union of null and
 * one type is that type, nullable; a union of one type is that type. A value takes the form of core's columns:
 * {@code Long} for INT32, {@code Double} for FLOAT32, the unscaled {@code BigInteger} for a decimal, to any depth.
 *
 * <p>The other direction, for a write, is the inverse ({@link #avro}, {@link #records}): the columns are the fields
 * of a record named {@code record}; INT8 and INT16 widen to int, DATE is int date, TIMESTAMP and TIME are the
 * microsecond forms core holds (long timestamp-micros, long time-micros), DECIMAL is bytes decimal with the field's
 * precision and scale (38 and 0 when absent, as parquet's writer), NULL is null, and a nullable type is
 * {@code ["null", T]} with no default. A nested record is named after the field holding it, in the namespace of the
 * record around it (Spark's scheme), so names are unique and the same for the same schema.
 *
 * <p>Failures throw a {@link Malformed}: UNSUPPORTED for a root other than a record, a union other than null and one
 * type, or a recursive type, naming the Avro type; INVALID for an unknown projected column, and on write for a field
 * name Avro does not allow or a column with no Avro form; CORRUPT for a reference to a type never declared.
 */
public final class Tables {

    /**
     * The name of the tables read.
     */
    private static final String NAME = "avro_data";

    /**
     * The name of the root record written.
     */
    private static final String ROOT = "record";

    /**
     * The precision of a decimal written without one, as parquet's writer.
     */
    private static final int PRECISION = 38;

    /**
     * Avro's rule for the names of fields and named types.
     */
    private static final Pattern RULE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    private final Definition definition;
    private final List<Member> members;
    private final Schema schema;

    private Tables(final Definition definition, final List<Member> members, final Schema schema) {
        this.definition = definition;
        this.members = members;
        this.schema = schema;
    }

    /**
     * The mapping of {@code definition}'s root record, its columns all fields or the projected ones in file order.
     * Only the selected fields are mapped, so a field with no core form fails only when it is read.
     *
     * @param definition the parsed schema
     * @param projection the columns to read, or null for all
     * @return the mapping
     */
    public static Tables of(final Definition definition, final List<String> projection) {
        if (!(definition.root() instanceof Struct root)) {
            throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Avro schema root must be a record for a table "
                    + "read, not " + label(definition.root())));
        }
        if (definition.size() > Definition.FIELDS) {
            throw new Malformed(new ErrorDetails(Kind.LIMIT, "Avro schema expands to more than the "
                    + Definition.FIELDS + " fields a table read allows"));
        }
        final var members = projection == null ? root.fields() : select(root, projection);
        final var fields = new ArrayList<Field>(members.size());
        for (final var member : members) {
            fields.add(new Mapper(definition).field(member.name(), member.type()));
        }
        final var schema = Schema.of(fields);
        if (!schema.ok()) {
            throw Malformed.corrupt(schema.error().message());
        }
        return new Tables(definition, List.copyOf(members), schema.value());
    }

    // The projected fields in file order; INVALID for a name the record lacks, as parquet's projection.
    private static List<Member> select(final Struct root, final List<String> projection) {
        final var names = new HashSet<String>();
        for (final var member : root.fields()) {
            names.add(member.name());
        }
        final var missing = projection.stream().filter(name -> !names.contains(name)).toList();
        if (!missing.isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown column(s) in projection: "
                    + String.join(", ", missing)));
        }
        return root.fields().stream().filter(member -> projection.contains(member.name())).toList();
    }

    private static Object scalar(final Object value) {
        return switch (value) {
            case Integer number -> number.longValue();
            case Float number -> number.doubleValue();
            case Decimal decimal -> decimal.unscaled();
            default -> value;
        };
    }

    // The one branch other than null of a union the mapping accepted; null for a union of null alone.
    private static Type branch(final Union union) {
        return union.branches().stream().filter(branch -> !nulled(branch)).findFirst().orElse(null);
    }

    private static boolean nulled(final Type type) {
        return type instanceof Primitive primitive && "null".equals(primitive.name());
    }

    /**
     * The Avro schema JSON of a table of {@code schema}: a record named {@code record} whose fields are the columns.
     * Throws an INVALID {@link Malformed} for a field name Avro does not allow or a column with no Avro form.
     *
     * @param schema the table's schema
     * @return the schema JSON
     */
    public static String avro(final Schema schema) {
        return JSON.write(record(ROOT, null, null, schema.fields()));
    }

    // A record of fields; column names the top-level column in messages, null for the root.
    private static Map<String, Object> record(final String name, final String space, final String column,
            final List<Field> fields) {
        final var full = space == null ? name : space + "." + name;
        final var members = new ArrayList<Object>(fields.size());
        for (final var field : fields) {
            final var owner = column == null ? field.name() : column;
            if (!RULE.matcher(field.name()).matches()) {
                throw Malformed.invalid("Avro column \"" + owner + "\" has the field name \"" + field.name()
                        + "\", which is not an Avro name ([A-Za-z_][A-Za-z0-9_]*)");
            }
            members.add(object("name", field.name(), "type", type(owner, full, field.name(), field)));
        }
        return space == null ? object("type", "record", "name", name, "fields", members)
                : object("type", "record", "name", name, "namespace", space, "fields", members);
    }

    // The Avro type of field: owner names the record a nested struct becomes, space is the enclosing record's.
    private static Object type(final String column, final String space, final String owner, final Field field) {
        final var type = switch (field.type()) {
            case NULL -> "null";
            case BOOLEAN -> "boolean";
            case INT8, INT16, INT32 -> "int";
            case INT64 -> "long";
            case FLOAT32 -> "float";
            case FLOAT64 -> "double";
            case STRING -> "string";
            case BINARY -> "bytes";
            case DATE -> object("type", "int", "logicalType", "date");
            case TIMESTAMP -> object("type", "long", "logicalType", "timestamp-micros");
            case TIME -> object("type", "long", "logicalType", "time-micros");
            case DECIMAL -> object("type", "bytes", "logicalType", "decimal", "precision",
                    field.precision() == null ? PRECISION : field.precision(),
                    "scale", field.scale() == null ? 0 : field.scale());
            case LIST -> {
                if (field.children().size() != 1) {
                    throw shapeless(column, field);
                }
                yield object("type", "array", "items", type(column, space, owner, field.children().getFirst()));
            }
            case MAP -> {
                final var pair = field.children().size() == 1 ? field.children().getFirst().children()
                        : List.<Field>of();
                if (pair.size() != 2) {
                    throw shapeless(column, field);
                }
                if (pair.getFirst().type() != DataType.STRING) {
                    throw Malformed.invalid("Avro column \"" + column + "\" is a map with " + pair.getFirst().type()
                            + " keys; Avro map keys are strings");
                }
                yield object("type", "map", "values", type(column, space, owner, pair.get(1)));
            }
            case STRUCT -> record(owner, space, column, field.children());
            // An interval has no Avro form.
            case INTERVAL -> throw Malformed.invalid("Column " + field.name() + " is " + field.type()
                    + ", which Avro cannot hold");
            // A fixed's name must be unique in the schema, so it is the column's and the field's.
            case UUID -> object("type", "fixed", "name", "uuid_" + column + "_" + owner, "size", 16, "logicalType",
                    "uuid");
        };
        return field.nullable() && field.type() != DataType.NULL ? List.of("null", type) : type;
    }

    private static Malformed shapeless(final String column, final Field field) {
        return Malformed.invalid("Avro column \"" + column + "\" has type " + field.type() + " with children "
                + field.children() + ", which has no Avro form: a list holds one element, a map one key_value "
                + "struct of a key and a value");
    }

    // A JSON object of key and value pairs, in order.
    private static Map<String, Object> object(final Object... pairs) {
        final var out = new LinkedHashMap<String, Object>();
        for (var index = 0; index < pairs.length; index += 2) {
            out.put((String) pairs[index], pairs[index + 1]);
        }
        return out;
    }

    /**
     * The records of {@code table} in the encoder's forms, for the schema {@link #avro} derives: a FLOAT32 value a
     * {@code Float}, to any depth; the other values as core holds them, which the encoder takes.
     *
     * @param table the table
     * @return one map per row, in the schema's field order
     */
    public static List<Map<String, Object>> records(final Table table) {
        final var fields = table.schema().fields();
        final var out = new ArrayList<Map<String, Object>>(table.size());
        for (var row = 0; row < table.size(); row++) {
            final var record = new LinkedHashMap<String, Object>();
            for (var index = 0; index < fields.size(); index++) {
                final var field = fields.get(index);
                record.put(field.name(), encoded(field, table.column(index).value(row)));
            }
            out.add(record);
        }
        return out;
    }

    private static Object encoded(final Field field, final Object value) {
        if (value == null) {
            return null;
        }
        return switch (field.type()) {
            case FLOAT32 -> ((Number) value).floatValue();
            case LIST -> {
                final var element = field.children().getFirst();
                final var out = new ArrayList<>();
                for (final var item : (List<?>) value) {
                    out.add(encoded(element, item));
                }
                yield out;
            }
            case MAP -> {
                final var entry = field.children().getFirst().children().get(1);
                final var out = new LinkedHashMap<Object, Object>();
                ((Map<?, ?>) value).forEach((key, item) -> out.put(key, encoded(entry, item)));
                yield out;
            }
            case STRUCT -> {
                final var map = (Map<?, ?>) value;
                final var out = new LinkedHashMap<String, Object>();
                for (final var child : field.children()) {
                    out.put(child.name(), encoded(child, map.get(child.name())));
                }
                yield out;
            }
            default -> value;
        };
    }

    /**
     * The name of {@code type} as a message gives it: a primitive's name and logical type, a named type's kind and
     * name, a union's branches.
     */
    private static String label(final Type type) {
        return switch (type) {
            case Primitive primitive -> primitive.logical() == null ? primitive.name()
                    : primitive.name() + " (" + primitive.logical() + ")";
            case Struct struct -> "record " + struct.name();
            case Array ignored -> "array";
            case Mapping ignored -> "map";
            case Enumeration ignored -> "enum";
            case Fixed fixed -> fixed.logical() == null ? "fixed" : "fixed (" + fixed.logical() + ")";
            case Reference reference -> reference.name();
            case Union union -> "union " + union.branches().stream().map(Tables::label).toList();
        };
    }

    /**
     * Throws INVALID for a column of {@code filter} the root record lacks, with parquet's message: Avro has no
     * statistics, so a filter prunes nothing, but a filter on a column that does not exist is a caller's error,
     * as for Parquet.
     *
     * @param filter the filter, or null for none
     */
    public void known(final RowFilter filter) {
        if (filter == null) {
            return;
        }
        final var names = new HashSet<String>();
        for (final var member : ((Struct) definition.root()).fields()) {
            names.add(member.name());
        }
        final var missing = filter.columns().stream().filter(name -> !names.contains(name)).sorted().toList();
        if (!missing.isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.INVALID, "Unknown column(s) in filter: "
                    + String.join(", ", missing)));
        }
    }

    /**
     * The schema of the tables read.
     *
     * @return the schema
     */
    public Schema schema() {
        return schema;
    }

    /**
     * Fresh places for {@link Container#next(List)}: an empty list for each field of the root record this mapping
     * reads, null for each it leaves out, in the root record's order.
     *
     * @return the places
     */
    public List<List<Object>> places() {
        final var fields = ((Struct) definition.root()).fields();
        final var out = new ArrayList<List<Object>>(fields.size());
        var next = 0;
        for (final var field : fields) {
            // The members are the root's own fields, in its order.
            final var kept = next < members.size() && members.get(next) == field;
            out.add(kept ? new ArrayList<>() : null);
            if (kept) {
                next++;
            }
        }
        return out;
    }

    /**
     * The table of the values decoded into {@code places}, each converted to its column's form in place.
     *
     * @param places places from {@link #places}, each list holding the decoded values of its field
     * @return the table, empty with the schema for no records
     */
    public Table table(final List<List<Object>> places) {
        final var columns = new ArrayList<Column>(members.size());
        for (final var place : places) {
            if (place != null) {
                final var index = columns.size();
                final var type = members.get(index).type();
                place.replaceAll(value -> value(type, value));
                columns.add(Malformed.unwrap(Columns.of(schema.get(index), place)));
            }
        }
        return Malformed.unwrap(Table.of(NAME, columns, schema));
    }

    /**
     * The tables of several {@link #table} calls joined, in order.
     *
     * @param pieces the tables, each of this mapping's schema
     * @return the joined table, empty with the schema for no pieces
     */
    public Table join(final List<Table> pieces) {
        if (pieces.isEmpty()) {
            return table(places());
        }
        if (pieces.size() == 1) {
            return pieces.getFirst();
        }
        final var columns = new ArrayList<Column>(members.size());
        for (var index = 0; index < members.size(); index++) {
            final var position = index;
            columns.add(Malformed.unwrap(Column.concat(pieces.stream().map(piece -> piece.column(position))
                    .toList())));
        }
        return Malformed.unwrap(Table.of(NAME, columns, schema));
    }

    // A decoded value in the form of core's columns: Long for int, Double for float, the unscaled BigInteger of a
    // decimal, to any depth.
    private Object value(final Type type, final Object value) {
        if (value == null) {
            return null;
        }
        return switch (type) {
            case Primitive ignored -> scalar(value);
            case Fixed ignored -> scalar(value);
            case Enumeration ignored -> value;
            case Reference reference -> value(definition.named().get(reference.name()), value);
            case Union union -> value(branch(union), value);
            case Array array -> {
                final var out = new ArrayList<>();
                for (final var item : (List<?>) value) {
                    out.add(value(array.items(), item));
                }
                yield Collections.unmodifiableList(out);
            }
            case Mapping mapping -> {
                final var out = new LinkedHashMap<String, Object>();
                ((Map<?, ?>) value).forEach((key, item) -> out.put((String) key, value(mapping.values(), item)));
                yield Collections.unmodifiableMap(out);
            }
            case Struct struct -> {
                final var record = (Map<?, ?>) value;
                final var out = new LinkedHashMap<String, Object>();
                for (final var member : struct.fields()) {
                    out.put(member.name(), value(member.type(), record.get(member.name())));
                }
                yield Collections.unmodifiableMap(out);
            }
        };
    }

    /**
     * The core fields of one mapping, tracking the named records on the path to fail on a recursive one.
     */
    private static final class Mapper {

        private final Definition definition;
        private final Set<String> path = new HashSet<>();

        Mapper(final Definition definition) {
            this.definition = definition;
        }

        private static Field primitive(final String name, final Primitive primitive) {
            final var physical = switch (primitive.name()) {
                case "null" -> DataType.NULL;
                case "boolean" -> DataType.BOOLEAN;
                case "int" -> DataType.INT32;
                case "long" -> DataType.INT64;
                case "float" -> DataType.FLOAT32;
                case "double" -> DataType.FLOAT64;
                case "bytes" -> DataType.BINARY;
                // A name that is no primitive (one with a logical type) decodes as a string.
                default -> DataType.STRING;
            };
            final var logical = primitive.logical() == null ? "" : primitive.logical();
            final var type = switch (logical) {
                case "date" -> DataType.DATE;
                case "timestamp-millis", "timestamp-micros", "local-timestamp-millis",
                        "local-timestamp-micros" -> DataType.TIMESTAMP;
                case "time-millis", "time-micros" -> DataType.TIME;
                case "uuid" -> physical == DataType.STRING ? DataType.UUID : physical;
                // The decoder makes a decimal of bytes only; on another physical type the value is kept.
                case "decimal" -> {
                    if (physical == DataType.BINARY) {
                        yield DataType.DECIMAL;
                    }
                    yield physical;
                }
                default -> physical;
            };
            if (type == DataType.DECIMAL) {
                return decimal(name, primitive.precision(), primitive.scale());
            }
            return Field.of(name, type, type == DataType.NULL);
        }

        private static Field decimal(final String name, final Long precision, final Long scale) {
            return new Field(name, DataType.DECIMAL, false, Map.of(), null, List.of(), precision.intValue(),
                    scale == null ? 0 : scale.intValue(), null);
        }

        private static Field nested(final String name, final DataType type, final List<Field> children) {
            return new Field(name, type, false, Map.of(), null, children, null, null, null);
        }

        /**
         * The field {@code name} of Avro {@code type}; {@code column} names the top-level column in messages.
         */
        Field field(final String name, final Type type) {
            return field(name, name, type);
        }

        private Field field(final String column, final String name, final Type type) {
            return switch (type) {
                case Union union -> {
                    final var branches = union.branches().stream().filter(branch -> !nulled(branch)).toList();
                    if (branches.size() > 1) {
                        throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Avro column \"" + column + "\" is a "
                                + label(union) + "; a table column holds only a union of null and one type"));
                    }
                    if (branches.isEmpty()) {
                        yield Field.of(name, DataType.NULL, true);
                    }
                    final var field = field(column, name, branches.getFirst());
                    yield field.withNullable(field.nullable() || branches.size() < union.branches().size());
                }
                case Reference reference -> {
                    final var resolved = definition.named().get(reference.name());
                    if (resolved == null) {
                        throw Malformed.corrupt("unknown Avro type " + reference.name());
                    }
                    yield field(column, name, resolved);
                }
                case Struct struct -> {
                    if (!path.add(struct.name())) {
                        throw new Malformed(new ErrorDetails(Kind.UNSUPPORTED, "Avro column \"" + column
                                + "\" has the recursive " + label(struct) + ", which a table cannot hold"));
                    }
                    final var children = new ArrayList<Field>();
                    for (final var member : struct.fields()) {
                        children.add(field(column, member.name(), member.type()));
                    }
                    path.remove(struct.name());
                    yield nested(name, DataType.STRUCT, children);
                }
                case Array array -> nested(name, DataType.LIST, List.of(field(column, "element", array.items())));
                case Mapping mapping -> nested(name, DataType.MAP, List.of(nested("key_value", DataType.STRUCT,
                        List.of(Field.of("key", DataType.STRING, false), field(column, "value", mapping.values())))));
                case Enumeration ignored -> Field.of(name, DataType.STRING, false);
                case Fixed fixed -> "decimal".equals(fixed.logical()) ? decimal(name, fixed.precision(), fixed.scale())
                        : Field.of(name, "uuid".equals(fixed.logical()) ? DataType.UUID : DataType.BINARY, false);
                case Primitive primitive -> primitive(name, primitive);
            };
        }
    }
}
