package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.DeltaLog.Action;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Domain;
import com.libdbm.bigdata.format.delta.DeltaLog.Metadata;
import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.DeltaLog.Transaction;
import com.libdbm.bigdata.format.delta.DeltaLog.Vector;
import com.libdbm.bigdata.util.JSON;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The JSON of the log's actions, read and written, and the dispatch of a log line to its action. {@code txn} and
 * {@code domainMetadata} are read for a snapshot to keep ({@link #transaction}, {@link #domain}); {@code commitInfo},
 * {@code cdc} and any other action are recognized and ignored. {@code metaData}, {@code add} and {@code remove} keep
 * the fields they were read with, so a rewrite or a checkpoint writes back what this library does not model. A
 * malformed line or action throws a CORRUPT {@link Malformed}, for malformed JSON or a field of the wrong type, its
 * message naming the action and the field.
 */
public final class Actions {

    private Actions() {
    }

    /**
     * The action one log line holds, its integers read exactly.
     *
     * @param line one line of a commit file, not blank
     * @return the action, or empty for an action this library ignores
     */
    public static Optional<Action> parse(final String line) {
        return read(object(line));
    }

    /**
     * The JSON object one log line holds, its integers read exactly.
     *
     * @param line one line of a commit file, not blank
     * @return the object
     */
    public static Map<?, ?> object(final String line) {
        if (!(Malformed.unwrap(JSON.parse(line, true)) instanceof Map<?, ?> object)) {
            throw Malformed.corrupt("Malformed Delta log line: not a JSON object");
        }
        return object;
    }

    /**
     * The {@code txn} action {@code json} holds.
     *
     * @param json the action's fields
     * @return the transaction
     */
    public static Transaction transaction(final Map<?, ?> json) {
        final var fields = new Fields("txn", json);
        final var version = fields.number("version");
        return new Transaction(fields.text("appId"), version == null ? 0 : version, fields.number("lastUpdated"));
    }

    /**
     * The {@code domainMetadata} action {@code json} holds, as it was read, once its {@code domain} is checked to be
     * a string.
     *
     * @param json the action's fields
     * @return the fields
     */
    public static Map<String, Object> domain(final Map<?, ?> json) {
        new Fields("domainMetadata", json).text("domain");
        return raw(json);
    }

    /**
     * The action a decoded log line or checkpoint row holds. The first of {@code protocol}, {@code metaData},
     * {@code add} and {@code remove} it has is read.
     *
     * @param object the decoded JSON object
     * @return the action, or empty for an action this library ignores
     */
    public static Optional<Action> read(final Map<?, ?> object) {
        if (object.containsKey("protocol")) {
            return Optional.of(protocol(body(object, "protocol")));
        }
        if (object.containsKey("metaData")) {
            return Optional.of(metadata(body(object, "metaData")));
        }
        if (object.containsKey("add")) {
            return Optional.of(add(body(object, "add")));
        }
        if (object.containsKey("remove")) {
            return Optional.of(remove(body(object, "remove")));
        }
        return Optional.empty();
    }

    private static Map<?, ?> body(final Map<?, ?> object, final String action) {
        if (object.get(action) instanceof Map<?, ?> body) {
            return body;
        }
        throw Malformed.corrupt("Malformed Delta " + action + " action: not a JSON object");
    }

    private static Protocol protocol(final Map<?, ?> json) {
        final var fields = new Fields("protocol", json);
        return new Protocol(fields.integer("minReaderVersion"), fields.integer("minWriterVersion"),
                fields.strings("readerFeatures"), fields.strings("writerFeatures"));
    }

    private static Metadata metadata(final Map<?, ?> json) {
        final var fields = new Fields("metaData", json);
        final var partitions = fields.strings("partitionColumns");
        final var configuration = fields.map("configuration");
        final var format = json.get("format");
        if (format != null && !(format instanceof Map<?, ?>)) {
            throw fields.wrong("format", "a JSON object", format);
        }
        final var options = format == null ? null : new Fields("metaData format", (Map<?, ?>) format).map("options");
        return new Metadata(fields.text("id"), fields.optional("name"), fields.text("schemaString"),
                partitions == null ? List.of() : partitions, configuration == null ? Map.of() : configuration,
                fields.whole("createdTime"), fields.optional("description"), options == null ? Map.of() : options,
                raw(json));
    }

    private static Add add(final Map<?, ?> json) {
        final var fields = new Fields("add", json);
        final var partitions = fields.map("partitionValues");
        final var size = fields.number("size");
        final var modified = fields.number("modificationTime");
        final var change = fields.flag("dataChange");
        return new Add(fields.text("path"), partitions == null ? Map.of() : partitions, size == null ? 0 : size,
                modified == null ? 0 : modified, change == null || change, fields.optional("stats"),
                vector(fields), fields.map("tags"), raw(json));
    }

    private static Remove remove(final Map<?, ?> json) {
        final var fields = new Fields("remove", json);
        final var change = fields.flag("dataChange");
        return new Remove(fields.text("path"), fields.number("deletionTimestamp"), change == null || change,
                vector(fields), raw(json));
    }

    private static Vector vector(final Fields parent) {
        final var value = parent.json.get("deletionVector");
        if (value == null) {
            return null;
        }
        if (!(value instanceof Map<?, ?> json)) {
            throw parent.wrong("deletionVector", "a JSON object", value);
        }
        final var fields = new Fields(parent.action + " deletionVector", json);
        final var offset = fields.whole("offset");
        if (offset != null && offset != offset.intValue()) {
            throw fields.wrong("offset", "a 32-bit integer", offset);
        }
        final var cardinality = fields.whole("cardinality");
        if (cardinality == null) {
            throw fields.wrong("cardinality", "an integer", null);
        }
        return new Vector(fields.text("storageType"), fields.text("pathOrInlineDv"),
                offset == null ? null : offset.intValue(), fields.integer("sizeInBytes"), cardinality);
    }

    /**
     * The text of a commit file: a {@code commitInfo} line holding the commit time and {@code info}'s fields, then one
     * line per action.
     *
     * @param info    the {@code commitInfo} fields beside the time; empty for none
     * @param actions the commit's actions
     * @return the text, UTF-8
     */
    public static byte[] commit(final Map<String, Object> info, final List<Action> actions) {
        final var first = new LinkedHashMap<String, Object>();
        first.put("timestamp", System.currentTimeMillis());
        first.putAll(info);
        final var text = new StringBuilder();
        text.append(JSON.write(Map.of("commitInfo", first))).append('\n');
        for (final var action : actions) {
            text.append(write(action)).append('\n');
        }
        return text.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * {@code action} as one line of JSON, its fields in a fixed order.
     *
     * @param action the action
     * @return the JSON text, without a line end
     */
    public static String write(final Action action) {
        return JSON.write(json(action));
    }

    /**
     * {@code action} as a JSON object, its fields in a fixed order: one key, the action's name, holding
     * its fields as read ({@code raw}) with the modelled ones put over them, an absent optional field left out.
     *
     * @param action the action
     * @return the JSON object
     */
    public static Map<String, Object> json(final Action action) {
        final var body = new LinkedHashMap<String, Object>();
        final String name;
        switch (action) {
            case Protocol protocol -> {
                name = "protocol";
                body.put("minReaderVersion", protocol.reader());
                body.put("minWriterVersion", protocol.writer());
                put(body, "readerFeatures", protocol.readerFeatures());
                put(body, "writerFeatures", protocol.writerFeatures());
            }
            case Metadata metadata -> {
                name = "metaData";
                body.putAll(metadata.raw());
                body.put("id", metadata.id());
                put(body, "name", metadata.name());
                put(body, "description", metadata.description());
                body.put("format", format(metadata));
                body.put("schemaString", metadata.schema());
                body.put("partitionColumns", metadata.partitions());
                body.put("configuration", metadata.configuration());
                put(body, "createdTime", metadata.created());
            }
            case Add add -> {
                name = "add";
                body.putAll(add.raw());
                put(body, "tags", add.tags());
                body.put("path", add.path());
                body.put("partitionValues", add.partitions());
                body.put("size", add.size());
                body.put("modificationTime", add.modified());
                body.put("dataChange", add.change());
                put(body, "stats", add.stats());
                put(body, "deletionVector", vector(add.vector()));
            }
            case Remove remove -> {
                name = "remove";
                body.putAll(remove.raw());
                body.put("path", remove.path());
                put(body, "deletionTimestamp", remove.deleted());
                body.put("dataChange", remove.change());
                put(body, "deletionVector", vector(remove.vector()));
            }
            case Transaction transaction -> {
                name = "txn";
                body.put("appId", transaction.app());
                body.put("version", transaction.version());
                put(body, "lastUpdated", transaction.updated());
            }
            case Domain domain -> {
                name = "domainMetadata";
                body.put("domain", domain.domain());
                body.put("configuration", domain.configuration());
                body.put("removed", domain.removed());
            }
        }
        return Map.of(name, body);
    }

    /**
     * The {@code format} of {@code metadata}: the one it was read with, its provider kept, and its options.
     */
    private static Map<String, Object> format(final Metadata metadata) {
        final var format = new LinkedHashMap<String, Object>();
        final var read = metadata.raw().get("format") instanceof Map<?, ?> map ? map : Map.of();
        read.forEach((key, value) -> format.put(String.valueOf(key), value));
        format.put("provider", read.get("provider") != null ? read.get("provider") : "parquet");
        format.put("options", metadata.options());
        return format;
    }

    /**
     * The fields of {@code json} as read, in order, a null kept.
     */
    private static Map<String, Object> raw(final Map<?, ?> json) {
        final var fields = new LinkedHashMap<String, Object>();
        json.forEach((key, value) -> fields.put(String.valueOf(key), value));
        return fields;
    }

    private static Map<String, Object> vector(final Vector vector) {
        if (vector == null) {
            return null;
        }
        final var json = new LinkedHashMap<String, Object>();
        json.put("storageType", vector.type());
        json.put("pathOrInlineDv", vector.path());
        put(json, "offset", vector.offset());
        json.put("sizeInBytes", vector.size());
        json.put("cardinality", vector.cardinality());
        return json;
    }

    /**
     * Puts {@code value} unless it is null.
     */
    private static void put(final Map<String, Object> json, final String key, final Object value) {
        if (value != null) {
            json.put(key, value);
        }
    }

    /**
     * The fields of one action's JSON object, each checked for its type as it is read.
     */
    private record Fields(String action, Map<?, ?> json) {

        /**
         * A required string.
         */
        String text(final String key) {
            final var value = json.get(key);
            if (value instanceof String text) {
                return text;
            }
            throw wrong(key, "a string", value);
        }

        /**
         * An optional string.
         */
        String optional(final String key) {
            final var value = json.get(key);
            return value == null ? null : text(key);
        }

        /**
         * A required 32-bit integer.
         */
        int integer(final String key) {
            final var value = whole(key);
            if (value == null || value != value.intValue()) {
                throw wrong(key, "a 32-bit integer", json.get(key));
            }
            return value.intValue();
        }

        /**
         * An optional integer.
         */
        Long whole(final String key) {
            return switch (json.get(key)) {
                case null -> null;
                case Long value -> value;
                case Integer value -> value.longValue();
                case Object value -> throw wrong(key, "an integer", value);
            };
        }

        /**
         * An optional non-negative integer, written as a JSON integer or as a number with no fraction
         * ({@code 672.0}). Anything else ({@code 1e999}, {@code 1.5}, {@code -1}, text) is CORRUPT naming the field.
         */
        Long number(final String key) {
            final var value = json.get(key);
            return switch (value) {
                case null -> null;
                case Long whole when whole >= 0 -> whole;
                case Integer whole when whole >= 0 -> whole.longValue();
                case Double real when Double.isFinite(real) && real >= 0 && real == Math.rint(real)
                        && real < 0x1p63 -> real.longValue();
                default -> throw wrong(key, "a non-negative integer", value);
            };
        }

        /**
         * An optional boolean.
         */
        Boolean flag(final String key) {
            return switch (json.get(key)) {
                case null -> null;
                case Boolean value -> value;
                case Object value -> throw wrong(key, "a boolean", value);
            };
        }

        /**
         * An optional list of strings.
         */
        List<String> strings(final String key) {
            return switch (json.get(key)) {
                case null -> null;
                case List<?> list -> {
                    final var strings = new ArrayList<String>(list.size());
                    for (final var item : list) {
                        if (!(item instanceof String text)) {
                            throw wrong(key, "a list of strings", list);
                        }
                        strings.add(text);
                    }
                    yield strings;
                }
                case Object value -> throw wrong(key, "a list of strings", value);
            };
        }

        /**
         * An optional map of strings, a value null kept.
         */
        Map<String, String> map(final String key) {
            return switch (json.get(key)) {
                case null -> null;
                case Map<?, ?> map -> {
                    final var strings = new LinkedHashMap<String, String>();
                    for (final var entry : map.entrySet()) {
                        if (!(entry.getKey() instanceof String name)
                                || entry.getValue() != null && !(entry.getValue() instanceof String)) {
                            throw wrong(key, "a map of strings", map);
                        }
                        strings.put(name, (String) entry.getValue());
                    }
                    yield strings;
                }
                case Object value -> throw wrong(key, "a map of strings", value);
            };
        }

        Malformed wrong(final String key, final String expected, final Object value) {
            return Malformed.corrupt("Malformed Delta " + action + " action: \"" + key + "\" is not " + expected
                    + " (got " + (value instanceof String text ? "\"" + text + "\"" : String.valueOf(value)) + ")");
        }
    }
}
