package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.util.JSON;

import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * An Iceberg table schema ({@code {"type":"struct","fields":[{id,name,type,required}]}}) to and from a core
 * {@link Schema}. Iceberg names each field by an id, carried on {@link Field#id}, and
 * writes {@code required}, the inverse of nullable. A list's element is the field {@code element}; a map holds one
 * {@code key_value} struct of {@code key} (not null) and {@code value}. Ids are addressed by dotted paths
 * ({@code col}, {@code col.child}, {@code col.element}, {@code col.key}, {@code col.value}).
 */
public final class Schemas {

    /**
     * The table property listing the field ids of the INTERVAL columns, a JSON list: each is declared
     * {@code fixed[16]} and its data files hold this library's 16-byte INTERVAL form, which another reader reads as
     * fixed bytes. Ids, not names, so a rename keeps the mark.
     */
    public static final String INTERVAL = "libbigdata.interval";
    private static final Pattern DECIMAL = Pattern.compile("^decimal\\(\\s*\\d+\\s*,\\s*\\d+\\s*\\)$");
    private static final Pattern FIXED = Pattern.compile("^fixed\\[\\s*(\\d+)\\s*]$");
    private static final Pattern SPACE = Pattern.compile("\\s");
    /**
     * Where a malformed schema is reported.
     */
    private static final String WHERE = "the table schema";

    private Schemas() {
    }

    /**
     * The core schema of an Iceberg schema object. {@code timestamp_ns} and
     * {@code timestamptz_ns} are TIMESTAMP. A {@code uuid} field is a STRING marked
     * {@link ParquetWriter#UUID} and a {@code fixed[n]} one a BINARY marked {@link ParquetWriter#FIXED} with its
     * length, so a write of the rows stores them as declared.
     *
     * @param json the schema object
     * @return the schema, each field carrying its id
     * @throws Malformed UNSUPPORTED for a type core has no form for ({@code variant}, {@code geometry},
     *                   {@code geography}, {@code unknown}) or an unknown type name, naming the column by its dotted path;
     *                   CORRUPT for a malformed type (a {@code decimal} or {@code fixed} without its parameters, an object of an
     *                   unknown kind, a type neither a string nor an object), naming the column, for a schema nested deeper
     *                   than {@link Limits#DEPTH} levels, a field of the wrong JSON type, or a duplicate id
     */
    public static Schema parse(final Map<?, ?> json) {
        bounded(json.get("fields"));
        final var schema = Schema.of(fields(json.get("fields"), "", new HashSet<>()));
        if (schema instanceof Err<Schema, ErrorDetails>(var error)) {
            throw Malformed.corrupt("Malformed Iceberg schema: " + error.message());
        }
        return schema.value();
    }

    /**
     * Refuses a schema a read cannot honour: a field, at any depth, with a non-null {@code initial-default} (version
     * 3), the value older data files lacking the column must read as. Default values are out of this module's scope,
     * and reading such a column NULL would be a silent wrong answer. A {@code write-default} alone does not change
     * what is read, so it is left as it is. Call it after {@link #parse}, which checks the schema's shape.
     *
     * @param json the schema object, already parsed
     * @throws Malformed UNSUPPORTED naming the column by its dotted path
     */
    public static void defaults(final Map<?, ?> json) {
        defaults((List<?>) json.get("fields"), "");
    }

    private static void defaults(final List<?> fields, final String parent) {
        for (final var item : fields) {
            final var field = (Map<?, ?>) item;
            final var path = parent + field.get("name");
            if (field.get("initial-default") != null) {
                throw Malformed.unsupported("Unsupported Iceberg initial-default for column \"" + path
                        + "\": default values are not read");
            }
            nested(field.get("type"), path);
        }
    }

    /**
     * {@link #defaults} over the struct fields inside a nested type.
     */
    private static void nested(final Object type, final String path) {
        if (type instanceof Map<?, ?> object) {
            switch ((String) object.get("type")) {
                case "struct" -> defaults((List<?>) object.get("fields"), path + ".");
                case "list" -> nested(object.get("element"), path + ".element");
                default -> {
                    nested(object.get("key"), path + ".key");
                    nested(object.get("value"), path + ".value");
                }
            }
        }
    }

    /**
     * Fails when a type in {@code fields} nests deeper than {@link Limits#DEPTH} (a struct, list or map a level),
     * before the recursive parse.
     */
    private static void bounded(final Object fields) {
        if (!(fields instanceof List<?> list)) {
            return;
        }
        final var pending = new ArrayDeque<Map.Entry<Object, Integer>>();
        for (final var field : list) {
            if (field instanceof Map<?, ?> object) {
                pending.push(new SimpleEntry<>(object.get("type"), 1));
            }
        }
        while (!pending.isEmpty()) {
            final var next = pending.pop();
            if (!(next.getKey() instanceof Map<?, ?> type)) {
                continue;
            }
            final int depth = next.getValue();
            if (depth > Limits.DEPTH) {
                throw Malformed.corrupt("Iceberg schema nests deeper than " + Limits.DEPTH + " levels");
            }
            final var children = new ArrayList<Object>();
            switch (type.get("type") instanceof String kind ? kind : "") {
                case "struct" -> {
                    if (type.get("fields") instanceof List<?> nested) {
                        for (final var field : nested) {
                            if (field instanceof Map<?, ?> object) {
                                children.add(object.get("type"));
                            }
                        }
                    }
                }
                case "list" -> children.add(type.get("element"));
                case "map" -> {
                    children.add(type.get("key"));
                    children.add(type.get("value"));
                }
                default -> {
                }
            }
            for (final var child : children) {
                pending.push(new SimpleEntry<>(child, depth + 1));
            }
        }
    }

    private static List<Field> fields(final Object json, final String parent, final Set<Integer> seen) {
        final var fields = new ArrayList<Field>();
        for (final var field : objects(json)) {
            if (!(field.get("name") instanceof String name)) {
                throw wrong("name", field.get("name"), "text");
            }
            final var path = parent + name;
            fields.add(field(path, name, field.get("type"), !flag(field, "required"), id(field, "id", path, seen),
                    seen));
        }
        return fields;
    }

    /**
     * A field named {@code name} of an Iceberg type: a name for a primitive, an object for a nested type.
     */
    private static Field field(final String path, final String name, final Object type, final boolean nullable,
            final Integer id, final Set<Integer> seen) {
        if (type instanceof Map<?, ?> object) {
            final var kind = object.get("type");
            if ("struct".equals(kind)) {
                return new Field(name, DataType.STRUCT, nullable, Map.of(), null,
                        fields(object.get("fields"), path + ".", seen), null, null, id);
            }
            if ("list".equals(kind)) {
                final var element = path + ".element";
                return new Field(name, DataType.LIST, nullable, Map.of(), null, List.of(field(element, "element",
                        object.get("element"), !flag(object, "element-required"),
                        id(object, "element-id", element, seen), seen)), null, null, id);
            }
            if ("map".equals(kind)) {
                final var key = path + ".key";
                final var value = path + ".value";
                final var keyed = field(key, "key", object.get("key"), false, id(object, "key-id", key, seen), seen);
                final var valued = field(value, "value", object.get("value"), !flag(object, "value-required"),
                        id(object, "value-id", value, seen), seen);
                return new Field(name, DataType.MAP, nullable, Map.of(), null, List.of(new Field("key_value",
                        DataType.STRUCT, false, Map.of(), null, List.of(keyed, valued), null, null, null)), null,
                        null, id);
            }
        }
        if (!(type instanceof String text)) {
            throw malformed(type, path);
        }
        if (text.startsWith("decimal")) {
            if (!DECIMAL.matcher(text).matches()) {
                throw malformed(type, path);
            }
            final var decimal = Malformed.unwrap(Conversions.meta(SPACE.matcher(text).replaceAll("")));
            return new Field(name, DataType.DECIMAL, nullable, Map.of(), null, List.of(), decimal.precision(),
                    decimal.scale(), id);
        }
        if (text.startsWith("fixed")) {
            final var width = width(text);
            if (width == null) {
                throw malformed(type, path);
            }
            return new Field(name, DataType.BINARY, nullable, Map.of(ParquetWriter.FIXED, width), null, List.of(),
                    null, null, id);
        }
        return new Field(name, primitive(text, path), nullable, Map.of(), null, List.of(), null, null, id);
    }

    /**
     * A malformed Iceberg type, CORRUPT naming the column.
     */
    private static Malformed malformed(final Object type, final String path) {
        return Malformed.corrupt("Malformed Iceberg type " + JSON.write(type) + " for column \"" + path + "\"");
    }

    /**
     * The length of a {@code fixed[n]} type, or null for any other.
     */
    private static Integer width(final Object type) {
        if (!(type instanceof String text)) {
            return null;
        }
        final var match = FIXED.matcher(text);
        if (!match.matches()) {
            return null;
        }
        try {
            return Integer.parseInt(match.group(1));
        } catch (final NumberFormatException error) {
            return null;
        }
    }

    /**
     * The core type of a primitive Iceberg type name.
     */
    private static DataType primitive(final String type, final String path) {
        return switch (type) {
            case "boolean" -> DataType.BOOLEAN;
            case "int" -> DataType.INT32;
            case "long" -> DataType.INT64;
            case "float" -> DataType.FLOAT32;
            case "double" -> DataType.FLOAT64;
            case "date" -> DataType.DATE;
            case "time" -> DataType.TIME;
            // Both read at UTC; the version 3 nanosecond forms read as TIMESTAMP.
            case "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns" -> DataType.TIMESTAMP;
            case "string" -> DataType.STRING;
            case "uuid" -> DataType.UUID;
            case "binary" -> DataType.BINARY;
            // Variant, geometry, geography, unknown and any other name are refused.
            default -> throw Malformed.unsupported("Unsupported Iceberg type \"" + type + "\" for column \"" + path
                    + "\"");
        };
    }

    /**
     * An optional boolean, false when absent.
     */
    private static boolean flag(final Map<?, ?> json, final String key) {
        return switch (json.get(key)) {
            case null -> false;
            case Boolean value -> value;
            case Object value -> throw wrong(key, value, "a boolean");
        };
    }

    /**
     * An optional field id, null when absent, recorded in {@code seen}: a repeated one is CORRUPT.
     */
    private static Integer id(final Map<?, ?> json, final String key, final String path, final Set<Integer> seen) {
        final var value = json.get(key);
        if (value == null) {
            return null;
        }
        final var id = integer(value, key);
        if (!seen.add(id)) {
            throw Malformed.corrupt("Malformed Iceberg schema: duplicate field id " + id + " (at \"" + path
                    + "\")");
        }
        return id;
    }

    private static int integer(final Object value, final String key) {
        if (value instanceof Long whole && whole == whole.intValue()) {
            return whole.intValue();
        }
        if (value instanceof Integer whole) {
            return whole;
        }
        // An integer past 32 bits is refused too, as no Iceberg id can be one.
        throw wrong(key, value, value instanceof Long ? "a 32-bit integer" : "an integer");
    }

    /**
     * The Iceberg type name of a primitive core type. INT8 and INT16 are {@code int}
     * (their data widened), TIMESTAMP is {@code timestamptz}, a DECIMAL
     * {@code decimal(P,S)} with 38 and 0 when absent, and any other type {@code string}.
     *
     * @param type      the core type
     * @param precision a decimal's precision, or null
     * @param scale     a decimal's scale, or null
     * @return the Iceberg type name
     */
    public static String name(final DataType type, final Integer precision, final Integer scale) {
        return switch (type) {
            case INT8, INT16, INT32 -> "int";
            case INT64 -> "long";
            case FLOAT32 -> "float";
            case FLOAT64 -> "double";
            case BOOLEAN -> "boolean";
            case BINARY -> "binary";
            case DATE -> "date";
            // Written over Parquet adjusted to UTC, so the type says so.
            case TIMESTAMP -> "timestamptz";
            case TIME -> "time";
            case DECIMAL -> "decimal(" + (precision == null ? 38 : precision) + "," + (scale == null ? 0 : scale)
                    + ")";
            default -> "string";
        };
    }

    /**
     * {@code schema} as an Iceberg schema object, schema id 0 and field ids 1 to N.
     *
     * @param schema the schema
     * @return the schema object
     */
    public static Map<String, Object> toJSON(final Schema schema) {
        return build(schema, 0, Map.of(), 0).json();
    }

    /**
     * Assign Iceberg field ids and produce both the schema object and the id-stamped schema, from one id counter
     * so the metadata ids and the data file's field ids agree. Ids go depth first: each field, then
     * the fields nested in it, then the next field. A field whose dotted path {@code reuse} names keeps that id; any
     * other gets the next fresh id, above every id in {@code reuse} and above {@code last} (the table's
     * {@code last-column-id}, which covers the ids of dropped columns too).
     *
     * @param schema the schema
     * @param id     the schema id
     * @param reuse  the ids to keep, by dotted path
     * @param last   the highest id the table has used, 0 for a new table
     * @return the schema object and the id-stamped schema
     */
    public static Built build(final Schema schema, final int id, final Map<String, Integer> reuse, final int last) {
        final var ids = new Ids(reuse, last);
        final var jsons = new ArrayList<Object>();
        final var stamped = new ArrayList<Field>();
        for (final var field : schema.fields()) {
            final var assigned = ids.of(field.name());
            final var emitted = emit(field, assigned, ids, field.name());
            jsons.add(object(assigned, field, emitted.type()));
            stamped.add(emitted.field());
        }
        final var json = new LinkedHashMap<String, Object>();
        json.put("type", "struct");
        json.put("schema-id", id);
        json.put("fields", jsons);
        return new Built(json, new Schema(stamped));
    }

    private static Map<String, Object> object(final int id, final Field field, final Object type) {
        final var json = new LinkedHashMap<String, Object>();
        json.put("id", id);
        json.put("name", field.name());
        json.put("required", !field.nullable());
        json.put("type", type);
        return json;
    }

    /**
     * One field's Iceberg type (a name, or an object for a nested type) and the field stamped with its ids.
     */
    private static Emitted emit(final Field field, final int id, final Ids ids, final String path) {
        return switch (field.type()) {
            case STRUCT -> {
                final var fields = new ArrayList<Object>();
                final var children = new ArrayList<Field>();
                for (final var child : field.children()) {
                    final var nested = path + "." + child.name();
                    final var assigned = ids.of(nested);
                    final var emitted = emit(child, assigned, ids, nested);
                    fields.add(object(assigned, child, emitted.type()));
                    children.add(emitted.field());
                }
                final var json = new LinkedHashMap<String, Object>();
                json.put("type", "struct");
                json.put("fields", fields);
                yield new Emitted(json, field.withId(id).withChildren(children));
            }
            case LIST -> {
                final var element = field.children().getFirst();
                final var assigned = ids.of(path + ".element");
                final var emitted = emit(element, assigned, ids, path + ".element");
                final var json = new LinkedHashMap<String, Object>();
                json.put("type", "list");
                json.put("element-id", assigned);
                json.put("element-required", !element.nullable());
                json.put("element", emitted.type());
                yield new Emitted(json, field.withId(id).withChildren(List.of(emitted.field())));
            }
            case MAP -> {
                final var entries = field.children().getFirst();
                final var keyId = ids.of(path + ".key");
                final var valueId = ids.of(path + ".value");
                final var key = emit(entries.children().getFirst(), keyId, ids, path + ".key");
                final var value = emit(entries.children().get(1), valueId, ids, path + ".value");
                final var json = new LinkedHashMap<String, Object>();
                json.put("type", "map");
                json.put("key-id", keyId);
                json.put("key", key.type());
                json.put("value-id", valueId);
                json.put("value-required", !entries.children().get(1).nullable());
                json.put("value", value.type());
                // The key_value struct itself carries no Iceberg id.
                yield new Emitted(json, field.withId(id).withChildren(List.of(entries.withChildren(
                        List.of(key.field(), value.field())))));
            }
            // Iceberg has no interval type, so it is fixed[16], its id listed in the INTERVAL table property.
            case INTERVAL -> new Emitted("fixed[16]", field.withId(id));
            // A field written as a UUID's bytes, or fixed bytes, is declared so, as a reader such as pyiceberg reads
            // its file by the type.
            default -> new Emitted(Converter.uuid(field) ? "uuid" : Converter.width(field) != null ? "fixed["
                    + Converter.width(field) + "]" : name(field.type(), field.precision(), field.scale()),
                    field.withId(id));
        };
    }

    /**
     * The ids of {@code current} (the table's schema object) that {@code schema} may keep on an overwrite:
     * those of each top-level column whose name and type are unchanged, nested ids included. A
     * column whose type changed is a new column to Iceberg and gets fresh ids, since reusing an id across an
     * incompatible type breaks every reader that binds old files by id. Types are compared as JSON values, so the
     * order of an object's keys does not matter.
     *
     * @param current the table's current schema object
     * @param schema  the incoming schema
     * @return the ids to keep, by dotted path
     */
    public static Map<String, Integer> reuse(final Map<?, ?> current, final Schema schema) {
        final var ids = ids(current);
        final var old = new LinkedHashMap<Object, Object>();
        for (final var field : objects(current.get("fields"))) {
            old.put(field.get("name"), canonical(field.get("type")));
        }
        for (final var field : objects(build(schema, 0, ids, 0).json().get("fields"))) {
            final var name = (String) field.get("name");
            if (!Objects.equals(old.get(name), canonical(field.get("type")))) {
                ids.keySet().removeIf(path -> path.equals(name) || path.startsWith(name + "."));
            }
        }
        return ids;
    }

    /**
     * A dotted path to field id map of an Iceberg schema object, so an append keeps the
     * data file's field ids in step with the metadata's.
     *
     * @param json the schema object
     * @return the ids, by dotted path, in schema order
     * @throws Malformed CORRUPT for a field, id or nested type of the wrong JSON type
     */
    public static Map<String, Integer> ids(final Map<?, ?> json) {
        final var map = new LinkedHashMap<String, Integer>();
        walk(objects(json.get("fields")), "", map);
        return map;
    }

    private static void walk(final List<Map<?, ?>> fields, final String prefix, final Map<String, Integer> map) {
        for (final var field : fields) {
            if (!(field.get("name") instanceof String name)) {
                throw wrong("name", field.get("name"), "text");
            }
            final var path = prefix.isEmpty() ? name : prefix + "." + name;
            map.put(path, integer(field.get("id"), "id"));
            walk(field.get("type"), path, map);
        }
    }

    private static void walk(final Object type, final String path, final Map<String, Integer> map) {
        if (!(type instanceof Map<?, ?> object)) {
            return;
        }
        switch (object.get("type") instanceof String kind ? kind : "") {
            case "struct" -> walk(objects(object.get("fields")), path, map);
            case "list" -> {
                map.put(path + ".element", integer(object.get("element-id"), "element-id"));
                walk(object.get("element"), path + ".element", map);
            }
            case "map" -> {
                map.put(path + ".key", integer(object.get("key-id"), "key-id"));
                map.put(path + ".value", integer(object.get("value-id"), "value-id"));
                walk(object.get("key"), path + ".key", map);
                walk(object.get("value"), path + ".value", map);
            }
            default -> {
            }
        }
    }

    /**
     * Whether an append of {@code incoming} fits the table schema {@code committed} by
     * structure, as Delta's append does. The field names and the Iceberg types {@code incoming} writes, nested ones
     * too, match in order; field ids, the order of an object's keys, and nullability at every depth are not structure,
     * the rows deciding nullability (a NULL in a required column is the writer's INVALID). The Iceberg type is
     * compared, so a {@code fixed[L]} column takes no BINARY; a {@code timestamp} column takes TIMESTAMP data as a
     * {@code timestamptz} one does, and a {@code uuid} column takes STRING data, as core holds a uuid, each written as
     * it declares ({@link #declare}).
     * <p>
     * An INTERVAL column matches a {@code fixed[16]} one whose id {@code intervals} lists, and no other.
     *
     * @param committed the table's current schema object
     * @param intervals the ids the table's {@link #INTERVAL} property lists ({@link #listed})
     * @param incoming  the schema of the rows
     * @return whether they match
     * @throws Malformed as {@link #parse} for a malformed {@code committed}
     */
    public static boolean same(final Map<?, ?> committed, final Set<Integer> intervals, final Schema incoming) {
        parse(committed);
        final var old = objects(committed.get("fields"));
        final var fresh = objects(toJSON(incoming).get("fields"));
        if (!matches(old, fresh)) {
            return false;
        }
        final var held = new HashSet<>(ids(committed).values());
        held.retainAll(intervals);
        return held.equals(intervals(build(incoming, 0, ids(committed), 0).schema()));
    }

    /**
     * The field ids the {@link #INTERVAL} property of {@code metadata} lists, empty when it has none.
     *
     * @param metadata the table metadata
     * @return the ids
     * @throws Malformed CORRUPT for a value that is not a JSON list of field ids
     */
    public static Set<Integer> listed(final Map<?, ?> metadata) {
        if (!(metadata.get("properties") instanceof Map<?, ?> properties) || properties.get(INTERVAL) == null) {
            return Set.of();
        }
        final var invalid = Malformed.corrupt("Iceberg property " + INTERVAL + " is not a JSON list of field ids");
        if (!(properties.get(INTERVAL) instanceof String text)
                || !(JSON.parse(text, true) instanceof Ok<Object, ErrorDetails>(var decoded))
                || !(decoded instanceof List<?> list)) {
            throw invalid;
        }
        final var ids = new HashSet<Integer>();
        for (final var item : list) {
            if (!(item instanceof Long id) || id != id.intValue()) {
                throw invalid;
            }
            ids.add(id.intValue());
        }
        return Set.copyOf(ids);
    }

    /**
     * The ids of the INTERVAL fields of {@code stamped}, at any depth (a list's element, a map's key or value
     * included): what the {@link #INTERVAL} property lists.
     *
     * @param stamped a schema whose fields carry their ids ({@link #build})
     * @return the ids
     */
    public static Set<Integer> intervals(final Schema stamped) {
        final var ids = new HashSet<Integer>();
        intervals(stamped.fields(), ids);
        return Set.copyOf(ids);
    }

    private static void intervals(final List<Field> fields, final Set<Integer> ids) {
        for (final var field : fields) {
            if (field.type() == DataType.INTERVAL && field.id() != null) {
                ids.add(field.id());
            }
            intervals(field.children(), ids);
        }
    }

    /**
     * {@code schema} (as {@link #parse} reads it) with each {@code fixed[16]} field whose id {@code intervals} lists,
     * at any depth, an INTERVAL. A listed field of another type keeps its own.
     *
     * @param schema    the parsed schema
     * @param intervals the ids the table's {@link #INTERVAL} property lists
     * @return the schema
     */
    public static Schema marked(final Schema schema, final Set<Integer> intervals) {
        return intervals.isEmpty() ? schema : new Schema(marked(schema.fields(), intervals), schema.metadata());
    }

    private static List<Field> marked(final List<Field> fields, final Set<Integer> intervals) {
        return fields.stream().map(field -> {
            if (field.type() == DataType.BINARY && intervals.contains(field.id())
                    && Integer.valueOf(16).equals(field.metadata().get(ParquetWriter.FIXED))) {
                return new Field(field.name(), DataType.INTERVAL, field.nullable(), Map.of(), null, List.of(), null,
                        null, field.id());
            }
            return field.children().isEmpty() ? field : field.withChildren(marked(field.children(), intervals));
        }).toList();
    }

    private static boolean matches(final List<Map<?, ?>> old, final List<Map<?, ?>> fresh) {
        if (old.size() != fresh.size()) {
            return false;
        }
        for (var i = 0; i < old.size(); i++) {
            if (!Objects.equals(old.get(i).get("name"), fresh.get(i).get("name"))
                    || !matches(old.get(i).get("type"), fresh.get(i).get("type"))) {
                return false;
            }
        }
        return true;
    }

    private static boolean matches(final Object old, final Object fresh) {
        if (old instanceof String text) {
            return fresh instanceof String now && primitive(text).equals(primitive(now));
        }
        if (!(old instanceof Map<?, ?> was) || !(fresh instanceof Map<?, ?> now)
                || !Objects.equals(was.get("type"), now.get("type"))) {
            return false;
        }
        return switch ((String) was.get("type")) {
            case "struct" -> matches(objects(was.get("fields")), objects(now.get("fields")));
            case "list" -> matches(was.get("element"), now.get("element"));
            default -> matches(was.get("key"), now.get("key")) && matches(was.get("value"), now.get("value"));
        };
    }

    /**
     * A primitive type as an append compares it, parsed rather than as its text. White space
     * is dropped ({@code decimal(12, 2)} is {@code decimal(12,2)}); a {@code timestamp} column takes
     * TIMESTAMP data, which this library declares {@code timestamptz}; a {@code uuid} column takes UUID data, or STRING
     * data of UUID text; and a {@code fixed[n]} column takes BINARY data, each written as it
     * declares ({@link #declare}).
     */
    private static String primitive(final String type) {
        final var compact = SPACE.matcher(type).replaceAll("");
        return switch (compact) {
            case "timestamp" -> "timestamptz";
            case "uuid" -> "string";
            default -> compact.startsWith("fixed[") ? "binary" : compact;
        };
    }

    /**
     * {@code stamped}, the id-stamped schema of an append or a rewrite, with each field the table's schema object
     * {@code committed} declares {@code timestamp} (no zone), at any depth, marked {@link ParquetWriter#LOCAL}:
     * the column written as the table declares it, Parquet not adjusted to UTC, its value the UTC
     * wall-clock time; and each field it declares {@code uuid} marked {@link ParquetWriter#UUID}, written as the
     * Iceberg spec stores a uuid, a 16-byte fixed of the UUID logical type. Call it once {@link #same} has matched the
     * two.
     *
     * @param stamped   the schema the data file is written with
     * @param committed the table's current schema object
     * @return the schema, marked
     */
    public static Schema declare(final Schema stamped, final Map<?, ?> committed) {
        final var objects = objects(committed.get("fields"));
        final var fields = new ArrayList<Field>(stamped.size());
        for (var i = 0; i < stamped.size(); i++) {
            fields.add(declare(stamped.get(i), objects.get(i).get("type")));
        }
        return new Schema(fields, stamped.metadata());
    }

    private static Field declare(final Field field, final Object type) {
        final var width = width(type);
        if (width != null) {
            final var metadata = new LinkedHashMap<String, Object>(field.metadata());
            metadata.put(ParquetWriter.FIXED, width);
            return field.withMetadata(metadata);
        }
        if ("timestamp".equals(type) || "uuid".equals(type)) {
            final var metadata = new LinkedHashMap<String, Object>(field.metadata());
            metadata.put("uuid".equals(type) ? ParquetWriter.UUID : ParquetWriter.LOCAL, true);
            return field.withMetadata(metadata);
        }
        if (!(type instanceof Map<?, ?> object)) {
            return field;
        }
        return switch ((String) object.get("type")) {
            case "struct" -> {
                final var objects = objects(object.get("fields"));
                final var children = new ArrayList<Field>(objects.size());
                for (var i = 0; i < objects.size(); i++) {
                    children.add(declare(field.children().get(i), objects.get(i).get("type")));
                }
                yield field.withChildren(children);
            }
            case "list" -> field.withChildren(List.of(declare(field.children().getFirst(), object.get("element"))));
            default -> {
                final var entries = field.children().getFirst();
                yield field.withChildren(List.of(entries.withChildren(List.of(
                        declare(entries.children().getFirst(), object.get("key")),
                        declare(entries.children().get(1), object.get("value"))))));
            }
        };
    }

    /**
     * The ids of the fields an Iceberg schema object declares {@code uuid}, at any depth (a list's element, a map's
     * key or value included): the columns read as UUID, which a data file may store as 16 bytes or as text.
     *
     * @param json the schema object, already parsed ({@link #parse})
     * @return the ids
     */
    public static Set<Integer> uuids(final Map<?, ?> json) {
        final var ids = new HashSet<Integer>();
        for (final var field : objects(json.get("fields"))) {
            uuids(field.get("type"), field.get("id"), ids);
        }
        return Set.copyOf(ids);
    }

    private static void uuids(final Object type, final Object id, final Set<Integer> ids) {
        if ("uuid".equals(type) && id != null) {
            ids.add(integer(id, "id"));
        }
        if (!(type instanceof Map<?, ?> object)) {
            return;
        }
        switch ((String) object.get("type")) {
            case "struct" -> {
                for (final var field : objects(object.get("fields"))) {
                    uuids(field.get("type"), field.get("id"), ids);
                }
            }
            case "list" -> uuids(object.get("element"), object.get("element-id"), ids);
            default -> {
                uuids(object.get("key"), object.get("key-id"), ids);
                uuids(object.get("value"), object.get("value-id"), ids);
            }
        }
    }

    /**
     * The field objects of a {@code fields} list.
     */
    private static List<Map<?, ?>> objects(final Object json) {
        if (!(json instanceof List<?> list)) {
            throw wrong("fields", json, "a list");
        }
        final var fields = new ArrayList<Map<?, ?>>(list.size());
        for (final var item : list) {
            if (!(item instanceof Map<?, ?> field)) {
                throw Malformed.corrupt("Malformed Iceberg metadata: \"fields\" holds " + JSON.write(item)
                        + ", not an object, in " + WHERE);
            }
            fields.add(field);
        }
        return fields;
    }

    /**
     * A JSON value with every integer a {@code Long}, so two values compare equal whatever built them.
     */
    private static Object canonical(final Object value) {
        return Malformed.unwrap(JSON.parse(JSON.write(value), true));
    }

    /**
     * The CORRUPT failure for {@code key} of a schema field, absent or not of the {@code kind} it should be.
     */
    private static Malformed wrong(final String key, final Object value, final String kind) {
        return Malformed.corrupt("Malformed Iceberg metadata: \"" + key + "\" " + (value == null ? "is absent"
                : "is not " + kind) + " in " + WHERE);
    }

    /**
     * A schema and the same schema with its Iceberg ids on every field.
     *
     * @param json   the Iceberg schema object
     * @param schema the schema with each field's id, which tags the Parquet data file
     */
    public record Built(Map<String, Object> json, Schema schema) {
    }

    /**
     * The id of each dotted path: the one to keep, or the next fresh one.
     */
    private static final class Ids {

        private final Map<String, Integer> reuse;
        private int next;

        private Ids(final Map<String, Integer> reuse, final int last) {
            this.reuse = reuse;
            this.next = Math.max(last, reuse.values().stream().mapToInt(Integer::intValue).max().orElse(0));
        }

        private int of(final String path) {
            final var kept = reuse.get(path);
            return kept != null ? kept : ++next;
        }
    }

    /**
     * One field's Iceberg {@code type} and the field with its ids.
     */
    private record Emitted(Object type, Field field) {
    }
}
