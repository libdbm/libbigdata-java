package com.libdbm.bigdata.format.parquet.internal.reader;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.schema.Layout;
import com.libdbm.bigdata.format.parquet.internal.schema.Leaf;
import com.libdbm.bigdata.format.parquet.internal.schema.Levels;
import com.libdbm.bigdata.format.parquet.internal.schema.Node;
import com.libdbm.bigdata.format.parquet.internal.schema.Tree;
import com.libdbm.bigdata.format.parquet.internal.thrift.ConvertedType;
import com.libdbm.bigdata.format.parquet.internal.thrift.LogicalType.Tag;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Reassembles nested columns of any depth from each leaf's values and levels, by the standard Dremel record
 * assembly, the inverse of the writer's shredding. LIST, MAP and STRUCT compose to any
 * depth; a list is a {@code List}, a map and a struct a {@code Map} (a struct's keys its members' names), each
 * unmodifiable and in order. A LIST's element follows the Parquet backward-compatibility rules (LogicalTypes.md), so
 * the legacy 2-level forms read as the lists they are.
 *
 * <p>A read assembles a window of records at a time from leaves that {@link Feed}s pull and drop
 * ({@link #assemble}); {@link #run} assembles whole leaves at once. Every failure is {@link Malformed}.
 */
public final class Dremel {

    private final Node root;
    private final Layout layout;
    private final List<Shape> shapes;
    private final String[] paths;
    private final Slot[] slots;
    private final Map<String, Leaf> flat;
    /**
     * The slot of each dotted path.
     */
    private final Map<String, Slot> shared = new HashMap<>();

    /**
     * An assembler of {@code leaves}, which must hold every leaf of {@code schema}, each starting a record: CORRUPT
     * for one it does not hold or one whose first repetition level is not 0.
     *
     * @param schema the flattened schema, root first
     * @param leaves each leaf by its dotted path
     */
    public Dremel(final List<SchemaElement> schema, final Map<String, Raw> leaves) {
        this(schema);
        for (var i = 0; i < paths.length; i++) {
            final var path = paths[i];
            if (path != null) {
                slots[i].raw = leaf(leaves, path);
            }
        }
    }

    /**
     * An assembler of windows of {@code schema}'s records, given their leaves by {@link #assemble}.
     *
     * @param schema the flattened schema, root first
     */
    public Dremel(final List<SchemaElement> schema) {
        this.root = Tree.build(schema);
        this.layout = Layout.of(schema);
        this.shapes = root.children().stream().map(Dremel::shape).toList();
        this.paths = new String[schema.size()];
        this.slots = new Slot[schema.size()];
        index(root, List.of());
        this.flat = new HashMap<>();
        for (final var leaf : Converter.leaves(schema)) {
            flat.put(leaf.name(), leaf);
        }
        for (var i = 0; i < paths.length; i++) {
            final var path = paths[i];
            if (path != null) {
                slots[i] = shared.computeIfAbsent(path, key -> new Slot(null));
            }
        }
    }

    /**
     * The leaf at {@code path} of {@code leaves}: every lookup assumes each leaf has column data, so a footer whose
     * columns disagree with its schema is CORRUPT, as is a leaf whose first repetition level is not 0.
     */
    private static Raw leaf(final Map<String, Raw> leaves, final String path) {
        final var raw = leaves.get(path);
        if (raw == null) {
            throw Malformed.corrupt("Parquet schema leaf \"" + Tree.name(path) + "\" has no column chunk");
        }
        if (raw.repetitions().length > 0 && raw.repetitions()[0] != 0) {
            throw Malformed.corrupt("Parquet column \"" + Tree.name(path) + "\" starts with repetition level "
                    + raw.repetitions()[0] + ": a record that never started (corrupt levels)");
        }
        return raw;
    }

    /**
     * Whether {@code schema} has a group or a repeated field, so its records need assembly. The assembler reads every
     * such schema; a LIST or MAP group of the wrong arity is CORRUPT when it is read.
     *
     * @param schema the flattened schema, root first
     * @return whether the schema nests
     */
    public static boolean nested(final List<SchemaElement> schema) {
        return Tree.build(schema).children().stream().anyMatch(node -> !node.leaf() || repeated(node));
    }

    private static boolean repeated(final Node node) {
        return node.element().repetition() == Repetition.REPEATED;
    }

    /**
     * The logical field {@code node} is. A repeated field outside a LIST or MAP is a list of
     * required elements.
     */
    private static Shape shape(final Node node) {
        final var name = name(node);
        if (repeated(node)) {
            return new Shape(Kind.LIST, node, name, false, List.of(plain(node, name, false)));
        }
        return plain(node, name, nullable(node));
    }

    /**
     * The logical field {@code node} is, its own repetition aside.
     */
    private static Shape plain(final Node node, final String name, final boolean nullable) {
        if (node.leaf()) {
            return new Shape(Kind.LEAF, node, name, nullable, List.of());
        }
        return switch (kind(node)) {
            case LIST -> {
                final var repeated = entries(node);
                yield new Shape(Kind.LIST, repeated, name, nullable, List.of(element(node, repeated)));
            }
            case MAP -> {
                final var repeated = entries(node);
                final var fields = repeated.children();
                if (fields.size() > 2) {
                    throw Malformed.corrupt("Parquet MAP \"" + name + "\" has " + fields.size()
                            + " fields per entry");
                }
                // A map with only keys is a list of its keys.
                yield new Shape(fields.size() == 1 ? Kind.LIST : Kind.MAP, repeated, name, nullable,
                        fields.stream().map(Dremel::shape).toList());
            }
            case LEAF, STRUCT -> new Shape(Kind.STRUCT, node, name, nullable,
                    node.children().stream().map(Dremel::shape).toList());
        };
    }

    /**
     * The one repeated field a LIST or MAP group {@code node} must hold, else CORRUPT.
     */
    private static Node entries(final Node node) {
        if (node.children().size() != 1 || !repeated(node.children().getFirst())) {
            throw Malformed.corrupt("Parquet LIST or MAP \"" + name(node) + "\" must hold one repeated field");
        }
        return node.children().getFirst();
    }

    /**
     * The element of the LIST {@code list} whose repeated field is {@code repeated}. The
     * repeated field is itself a required element ({@link #itself}); otherwise its one field is the element.
     */
    private static Shape element(final Node list, final Node repeated) {
        return itself(list, repeated) ? plain(repeated, name(repeated), false)
                : shape(repeated.children().getFirst());
    }

    // ---- the backward-compatibility rules

    /**
     * Whether the repeated field {@code repeated} of the LIST {@code list} is itself the element, by the
     * backward-compatibility rules: when it is a primitive, a group of several fields or of one repeated field, or a
     * one-field group named {@code array} or {@code <list>_tuple}.
     */
    private static boolean itself(final Node list, final Node repeated) {
        final var name = name(repeated);
        final var fields = repeated.children();
        return fields.size() != 1 || repeated(fields.getFirst()) || name.equals("array")
                || name.equals(name(list) + "_tuple");
    }

    private static Node first(final Node node) {
        var current = node;
        while (!current.leaf()) {
            current = current.children().getFirst();
        }
        return current;
    }

    private static List<Node> leaves(final Node node, final List<Node> out) {
        if (node.leaf()) {
            out.add(node);
        } else {
            for (final var child : node.children()) {
                leaves(child, out);
            }
        }
        return out;
    }

    /**
     * What the group {@code node} is by its annotation: a LIST, a MAP (or a MAP_KEY_VALUE outside one), else a struct.
     */
    private static Kind kind(final Node node) {
        final var element = node.element();
        final var converted = element.converted();
        if (converted == ConvertedType.LIST || element.logical() == Tag.LIST) {
            return Kind.LIST;
        }
        if (converted == ConvertedType.MAP || converted == ConvertedType.MAP_KEY_VALUE
                || element.logical() == Tag.MAP) {
            return Kind.MAP;
        }
        return Kind.STRUCT;
    }

    private static String name(final Node node) {
        return node.element().name() == null ? "" : node.element().name();
    }

    private static boolean nullable(final Node node) {
        return node.element().repetition() != Repetition.REQUIRED;
    }

    /**
     * The one field walk, shared by the assembly and by {@link #fields}; {@code leaves} gives each leaf's field.
     */
    private static Field field(final Shape shape, final Function<Shape, Field> leaves) {
        final var children = new ArrayList<Field>();
        for (final var child : shape.children()) {
            children.add(field(child, leaves));
        }
        return switch (shape.kind()) {
            case LEAF -> leaves.apply(shape);
            case STRUCT -> nested(shape.name(), DataType.STRUCT, shape.nullable(), children);
            case LIST -> nested(shape.name(), DataType.LIST, shape.nullable(), children);
            case MAP -> nested(shape.name(), DataType.MAP, shape.nullable(),
                    List.of(nested("key_value", DataType.STRUCT, false, children)));
        };
    }

    private static Field nested(final String name, final DataType type, final boolean nullable,
            final List<Field> children) {
        return new Field(name, type, nullable, Map.of(), null, children, null, null, null);
    }

    /**
     * The top-level fields the assembly produces for {@code schema}, from the schema alone. A nested file's schema is
     * these, the fields its batches carry, not its dotted leaves. Each leaf's type, precision, scale and id are those
     * {@link Converter#leaves} gives it, and each top-level field, a group included, has its own field id; CORRUPT for
     * a leaf it does not list.
     *
     * @param schema the flattened schema, root first
     * @return the fields
     */
    public static List<Field> fields(final List<SchemaElement> schema) {
        final var root = Tree.build(schema);
        final var flat = new HashMap<String, Leaf>();
        for (final var leaf : Converter.leaves(schema)) {
            flat.put(leaf.name(), leaf);
        }
        final var paths = new HashMap<Integer, String>();
        for (final var child : root.children()) {
            paths(child, List.of(), paths);
        }
        final var out = new ArrayList<Field>();
        for (final var child : root.children()) {
            final var field = field(shape(child), leaf -> {
                final var path = paths.get(leaf.node().index());
                final var found = flat.get(path);
                if (found == null) {
                    throw Malformed.corrupt("Parquet leaf \"" + Tree.name(path) + "\" missing from the "
                            + "flattened schema (corrupt or unsupported schema shape)");
                }
                return new Field(leaf.name(), found.type(), leaf.nullable(), found.metadata(), null, List.of(),
                        found.precision(), found.scale(), found.id());
            });
            // A top-level field keeps its id, so a projection can choose it by id.
            out.add(new Field(field.name(), field.type(), field.nullable(), field.metadata(), field.qualifier(),
                    field.children(), field.precision(), field.scale(), child.element().id()));
        }
        return out;
    }

    private static void paths(final Node node, final List<String> prefix, final Map<Integer, String> paths) {
        final var path = Tree.segments(prefix, node);
        paths.put(node.index(), Tree.key(path));
        for (final var child : node.children()) {
            paths(child, path, paths);
        }
    }

    /**
     * Records each leaf's key ({@link Tree#key}), so leaves are told apart by their segments.
     */
    private void index(final Node node, final List<String> prefix) {
        for (final var child : node.children()) {
            final var path = Tree.segments(prefix, child);
            if (child.leaf()) {
                paths[child.index()] = Tree.key(path);
            } else {
                index(child, path);
            }
        }
    }

    /**
     * The maximum levels of {@code node}.
     */
    private Levels levels(final Node node) {
        return layout.levels(node.index());
    }

    // ---- the assembly

    /**
     * The first {@code count} records of {@code leaves}, which every leaf must hold whole, as one column per
     * top-level field. Each leaf is read from its start; {@link #taken} then gives the values
     * taken from it, which the caller drops before the next window.
     *
     * @param leaves each leaf by its dotted path, from its first value not yet taken
     * @param count  the records to assemble
     * @return the fields and columns
     */
    public Built assemble(final Map<String, Raw> leaves, final int count) {
        shared.forEach((path, slot) -> {
            slot.raw = leaves.get(path);
            slot.position = 0;
        });
        for (var i = 0; i < paths.length; i++) {
            if (paths[i] != null && slots[i].raw == null) {
                throw Malformed.corrupt("Parquet schema leaf \"" + Tree.name(paths[i]) + "\" has no column chunk");
            }
        }
        final var fields = new ArrayList<Field>();
        final var columns = new ArrayList<Column>();
        for (final var shape : shapes) {
            final var rows = new ArrayList<Object>(count);
            for (var i = 0; i < count; i++) {
                // Each call takes exactly one record.
                rows.add(value(shape));
            }
            fields.add(field(shape));
            columns.add(column(shape, rows));
        }
        return new Built(fields, columns);
    }

    // ---- positions

    /**
     * The values the last {@link #assemble} took from the leaf at {@code path}.
     *
     * @param path the leaf's dotted path
     * @return the count
     */
    public int taken(final String path) {
        return shared.get(path).position;
    }

    /**
     * Every record, as one column per top-level field; each field's leaves are read from their start.
     *
     * @return the fields and columns
     */
    public Built run() {
        final var fields = new ArrayList<Field>();
        final var columns = new ArrayList<Column>();
        for (final var shape : shapes) {
            for (final var leaf : leaves(shape.node(), new ArrayList<>())) {
                slot(leaf).position = 0;
            }
            final var driver = slot(first(shape.node()));
            final var total = driver.raw.repetitions().length;
            final var rows = new ArrayList<Object>();
            // Each value takes exactly one record, the driver returning to a level-0 boundary.
            while (driver.position < total) {
                rows.add(value(shape));
            }
            fields.add(field(shape));
            columns.add(column(shape, rows));
        }
        return new Built(fields, columns);
    }

    private Column column(final Shape shape, final List<Object> rows) {
        return Malformed.unwrap(ListColumn.of(shape.name(), type(shape), rows, true));
    }

    private Object value(final Shape shape) {
        final var node = shape.node();
        return switch (shape.kind()) {
            case LEAF -> {
                final var slot = slot(node);
                final var raw = slot.raw;
                final var position = slot.position;
                if (position >= raw.values().size() || position >= raw.definitions().length) {
                    throw Malformed.corrupt("Column " + Tree.name(paths[node.index()]) + " ran out of values");
                }
                slot.position = position + 1;
                yield raw.definitions()[position] == raw.definition() ? raw.values().get(position) : null;
            }
            case STRUCT -> {
                if (peek(first(node)) < levels(node).definition()) {
                    consume(node);
                    yield null;
                }
                final var out = new LinkedHashMap<String, Object>();
                for (final var child : shape.children()) {
                    out.put(child.name(), value(child));
                }
                yield Collections.unmodifiableMap(out);
            }
            case LIST, MAP -> {
                // The node is the repeated field: one level below it the collection is empty, and below that NULL.
                final var driver = first(node);
                final var definition = peek(driver);
                final var level = levels(node).definition() - 1;
                final var map = shape.kind() == Kind.MAP;
                if (definition <= level) {
                    consume(node);
                    if (definition < level) {
                        yield null;
                    }
                    yield map ? Map.of() : List.of();
                }
                final var repetition = levels(node).repetition();
                if (map) {
                    final var out = new LinkedHashMap<Object, Object>();
                    // By content: a binary key decodes to a fresh array each time.
                    final var keys = new HashSet<Object>();
                    do {
                        final var key = value(shape.children().getFirst());
                        if (!keys.add(key instanceof byte[] bytes ? ByteBuffer.wrap(bytes) : key)) {
                            // A map value holds each key once; keeping the last would lose the others silently.
                            throw Malformed.corrupt("Parquet map column \"" + shape.name() + "\" repeats the key "
                                    + key + " in one row");
                        }
                        out.put(key, value(shape.children().get(1)));
                    } while (!end(driver) && repetition(driver) == repetition);
                    yield Collections.unmodifiableMap(out);
                }
                final var out = new ArrayList<Object>();
                do {
                    out.add(value(shape.children().getFirst()));
                } while (!end(driver) && repetition(driver) == repetition);
                yield Collections.unmodifiableList(out);
            }
        };
    }

    private Slot slot(final Node leaf) {
        return slots[leaf.index()];
    }

    private void consume(final Node node) {
        for (final var leaf : leaves(node, new ArrayList<>())) {
            slot(leaf).position++;
        }
    }

    /**
     * The definition level at the leaf's position, or -1 past its end.
     */
    private int peek(final Node leaf) {
        final var slot = slot(leaf);
        return slot.position < slot.raw.definitions().length ? slot.raw.definitions()[slot.position] : -1;
    }

    // ---- fields

    /**
     * The repetition level at the leaf's position, or 0 past its end.
     */
    private int repetition(final Node leaf) {
        final var slot = slot(leaf);
        return slot.position < slot.raw.repetitions().length ? slot.raw.repetitions()[slot.position] : 0;
    }

    private boolean end(final Node leaf) {
        final var slot = slot(leaf);
        return slot.position >= slot.raw.repetitions().length;
    }

    private DataType type(final Shape shape) {
        return switch (shape.kind()) {
            case LEAF -> slot(shape.node()).raw.type();
            case LIST -> DataType.LIST;
            case MAP -> DataType.MAP;
            case STRUCT -> DataType.STRUCT;
        };
    }

    /**
     * The field the assembly produces for {@code shape}: each leaf with its decoded type and the precision and scale
     * {@link Converter#leaves} gives it, so a nested decimal is typed as {@link #fields} types it.
     */
    private Field field(final Shape shape) {
        return field(shape, leaf -> {
            final var found = flat.get(paths[leaf.node().index()]);
            return new Field(leaf.name(), type(leaf), leaf.nullable(), found == null ? Map.of() : found.metadata(),
                    null, List.of(), found == null ? null : found.precision(), found == null ? null : found.scale(),
                    null);
        });
    }

    /**
     * The kinds of logical field the assembler builds.
     */
    private enum Kind {
        LEAF, STRUCT, LIST, MAP
    }

    /**
     * A leaf's decoded values and levels, with no record assembly.
     *
     * @param values      the values in their logical form, null where the definition level is below the leaf's
     * @param repetitions the repetition level of each value
     * @param definitions the definition level of each value
     * @param definition  the leaf's maximum definition level
     * @param repetition  the leaf's maximum repetition level
     * @param type        the leaf's type
     */
    public record Raw(List<Object> values, int[] repetitions, int[] definitions, int definition, int repetition,
            DataType type) {
    }

    /**
     * Assembled top-level fields and their columns, one of each per field.
     *
     * @param fields  the fields
     * @param columns the columns, in the same order
     */
    public record Built(List<Field> fields, List<Column> columns) {

        /**
         * Copies the components.
         *
         * @param fields  the fields
         * @param columns the columns, in the same order
         */
        public Built {
            fields = List.copyOf(fields);
            columns = List.copyOf(columns);
        }
    }

    /**
     * A logical field over the schema tree, after the backward-compatibility rules.
     *
     * @param kind     what the field is
     * @param node     the leaf, the struct's group, or the repeated field of a list or map
     * @param name     the field's name
     * @param nullable whether the field may be null
     * @param children a struct's fields, a list's element, or a map's key and value
     */
    private record Shape(Kind kind, Node node, String name, boolean nullable, List<Shape> children) {
    }

    /**
     * A leaf's values and the position of its next one; leaves with the same dotted path share one.
     */
    private static final class Slot {

        private Raw raw;
        private int position;

        Slot(final Raw raw) {
            this.raw = raw;
        }
    }
}
