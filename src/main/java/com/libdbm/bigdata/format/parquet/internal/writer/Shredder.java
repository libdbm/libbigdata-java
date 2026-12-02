package com.libdbm.bigdata.format.parquet.internal.writer;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.encoding.RLE;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * Dremel striping of a nested column into its leaf columns, to any depth of lists, structs and maps. The tree of a
 * field mirrors the Parquet groups {@link Converter#elements} writes for it: a list's synthetic {@code list} level and
 * a map's {@code key_value} level are repeated, so each adds one to the repetition and the definition level of what is
 * under it; an optional node adds one to the definition level. A null container, an empty list and an empty map give
 * every leaf under it one null slot.
 *
 * <p>Failures throw {@link Malformed} (INVALID): a list field without exactly one child, a map field without a single
 * key and value struct child, a null in a required leaf, a value of the wrong class, or a leaf value its physical type
 * cannot hold.
 */
final class Shredder {

    private Shredder() {
    }

    /**
     * Shreds the top-level nested {@code field}'s {@code values}, one a row, into its leaf columns.
     *
     * @param field  a list, struct or map field
     * @param values the rows' values: a {@link List} for a list, a {@link Map} for a struct or a map, null for null
     * @return the leaf columns, in schema order
     */
    static List<Leaf> shred(final Field field, final List<Object> values) {
        if (!field.type().nested()) {
            throw new IllegalArgumentException("shred called on non-nested " + field.type().label());
        }
        final var node = build(field, List.of(field.name()), 0, 0);
        for (final var value : values) {
            dissect(node, value, 0, 0, 0);
        }
        return node.stripes().stream().map(Stripe::leaf).toList();
    }

    /**
     * The tree of {@code field}. {@code repetition} and {@code definition} are the levels at
     * which the node's parent is present.
     */
    private static Node build(final Field field, final List<String> path, final int repetition,
                              final int definition) {
        final var optional = field.nullable();
        final var present = definition + (optional ? 1 : 0);
        switch (field.type()) {
            case STRUCT -> {
                final var members = new ArrayList<Member>();
                final var stripes = new ArrayList<Stripe>();
                for (final var member : field.children()) {
                    final var node = build(member, append(path, member.name()), repetition, present);
                    members.add(new Member(member.name(), node));
                    stripes.addAll(node.stripes());
                }
                return new Struct(String.join(".", path), optional, List.copyOf(members), List.copyOf(stripes));
            }
            case LIST -> {
                if (field.children().size() != 1) {
                    throw Malformed.invalid("list field \"" + field.name() + "\" must have exactly one element child; "
                            + "got " + field.children().size());
                }
                // The synthetic 'list' level is repeated: one more repetition and definition level.
                final var element = build(field.children().getFirst(), append(path, "list", "element"),
                        repetition + 1, present + 1);
                return new Sequence(String.join(".", path), optional, element);
            }
            case MAP -> {
                if (field.children().size() != 1 || field.children().getFirst().children().size() < 2) {
                    throw Malformed.invalid("map field \"" + field.name() + "\" must have a single key_value struct "
                            + "child whose children are [key, value]; got a malformed shape");
                }
                final var entries = field.children().getFirst().children();
                // The synthetic 'key_value' level is repeated; keys are required (pyarrow refuses optional ones).
                final var key = build(entries.getFirst().withNullable(false), append(path, "key_value", "key"),
                        repetition + 1, present + 1);
                final var value = build(entries.get(1), append(path, "key_value", "value"), repetition + 1,
                        present + 1);
                final var stripes = new ArrayList<>(key.stripes());
                stripes.addAll(value.stripes());
                return new Mapping(String.join(".", path), optional, key, value, List.copyOf(stripes));
            }
            default -> {
                return new Scalar(new Stripe(path, field, optional, repetition, present));
            }
        }
    }

    private static List<String> append(final List<String> path, final String... names) {
        final var out = new ArrayList<>(path);
        out.addAll(List.of(names));
        return List.copyOf(out);
    }

    /**
     * Appends one null slot at {@code repetition} and {@code definition} to every leaf under {@code node}.
     */
    private static void nulls(final Node node, final int repetition, final int definition) {
        for (final var stripe : node.stripes()) {
            stripe.add(null, repetition, definition);
        }
    }

    /**
     * Stripes {@code value} through {@code node}. {@code depth} is the number of repeated
     * ancestors entered so far.
     */
    private static void dissect(final Node node, final Object value, final int repetition, final int definition,
                                final int depth) {
        switch (node) {
            case Scalar(final var stripe) -> {
                if (value == null && !stripe.optional) {
                    throw Malformed.invalid("Field " + String.join(".", stripe.path) + " is required but holds a "
                            + "null");
                }
                if (value == null) {
                    stripe.add(null, repetition, definition);
                } else {
                    final var physical = Converter.physical(stripe.field.type(), stripe.precision(), value);
                    stripe.add(Writer.physical(stripe.field, stripe.type(), physical), repetition,
                            definition + (stripe.optional ? 1 : 0));
                }
            }
            case Struct struct -> {
                if (struct.optional() && value == null) {
                    nulls(struct, repetition, definition);
                    return;
                }
                final var present = definition + (struct.optional() ? 1 : 0);
                final Map<?, ?> map = cast(value, Map.class, "struct", struct.path());
                for (final var member : struct.members()) {
                    dissect(member.node(), map == null ? null : map.get(member.name()), repetition, present, depth);
                }
            }
            case Sequence sequence -> {
                if (sequence.optional() && value == null) {
                    nulls(sequence, repetition, definition);
                    return;
                }
                final var present = definition + (sequence.optional() ? 1 : 0);
                final List<?> list = cast(value, List.class, "list", sequence.path());
                if (list == null || list.isEmpty()) {
                    // A present but empty list.
                    nulls(sequence.element(), repetition, present);
                    return;
                }
                final var level = depth + 1;
                for (var i = 0; i < list.size(); i++) {
                    dissect(sequence.element(), list.get(i), i == 0 ? repetition : level, present + 1, level);
                }
            }
            case Mapping mapping -> {
                if (mapping.optional() && value == null) {
                    nulls(mapping, repetition, definition);
                    return;
                }
                final var present = definition + (mapping.optional() ? 1 : 0);
                final Map<?, ?> map = cast(value, Map.class, "map", mapping.path());
                if (map == null || map.isEmpty()) {
                    // A present but empty map.
                    nulls(mapping.key(), repetition, present);
                    nulls(mapping.value(), repetition, present);
                    return;
                }
                final var level = depth + 1;
                var first = true;
                for (final var entry : map.entrySet()) {
                    final var current = first ? repetition : level;
                    dissect(mapping.key(), entry.getKey(), current, present + 1, level);
                    dissect(mapping.value(), entry.getValue(), current, present + 1, level);
                    first = false;
                }
            }
        }
    }

    /**
     * {@code value} as a {@code kind}, null as null, or {@link Malformed} (INVALID) for a value of another class in the
     * {@code type} field at {@code path}.
     */
    private static <T> T cast(final Object value, final Class<T> kind, final String type, final String path) {
        if (value == null || kind.isInstance(value)) {
            return kind.cast(value);
        }
        throw Malformed.invalid("Field " + path + " of type " + type + " holds a " + value.getClass().getSimpleName()
                + " where it needs a " + kind.getSimpleName());
    }

    /**
     * A node of the striping tree.
     */
    private sealed interface Node permits Scalar, Struct, Sequence, Mapping {

        /**
         * The leaves under this node, in schema order.
         */
        List<Stripe> stripes();
    }

    /**
     * One shredded leaf column.
     *
     * @param path        the leaf's path in the schema, the top-level field first
     * @param type        its physical type
     * @param values      its physical values, one per slot, null for a slot with no value
     * @param repetitions each slot's repetition level, or null when the leaf does not repeat
     * @param definitions each slot's definition level, or null when the leaf is required to the root
     * @param repeat      the bit width of the repetition levels
     * @param width       the bit width of the definition levels
     * @param signed      whether its fixed-length bytes order as signed two's complement (a decimal)
     */
    record Leaf(List<String> path, ParquetType type, List<Object> values, int[] repetitions, int[] definitions,
                int repeat, int width, boolean signed) {
    }

    /**
     * A leaf as it is striped.
     */
    private static final class Stripe {

        private final List<String> path;
        private final Field field;
        private final boolean optional;
        private final int repetition;
        private final int definition;
        private final List<Object> values = new ArrayList<>();
        private int[] repetitions = new int[16];
        private int[] definitions = new int[16];

        /**
         * A leaf at {@code path} of the scalar {@code field}, its own optionality {@code optional}, under
         * {@code repetition} and {@code definition} as its maximum levels.
         */
        private Stripe(final List<String> path, final Field field, final boolean optional, final int repetition,
                       final int definition) {
            this.path = path;
            this.field = field;
            this.optional = optional;
            this.repetition = repetition;
            this.definition = definition;
        }

        private void add(final Object value, final int level, final int depth) {
            final var size = values.size();
            if (size == repetitions.length) {
                repetitions = Arrays.copyOf(repetitions, size * 2);
                definitions = Arrays.copyOf(definitions, size * 2);
            }
            values.add(value);
            repetitions[size] = level;
            definitions[size] = depth;
        }

        private ParquetType type() {
            if (Converter.uuid(field) || Converter.width(field) != null) {
                return ParquetType.FIXED_LEN_BYTE_ARRAY;
            }
            return field.type() == DataType.DECIMAL ? Converter.decimal(precision()).type()
                    : Converter.physical(field.type());
        }

        private int precision() {
            return field.precision() != null ? field.precision() : 38;
        }

        /**
         * The leaf column: levels only where their maximum is above 0, as a reader reads them only then.
         */
        private Leaf leaf() {
            final var size = values.size();
            return new Leaf(path, type(), values, repetition > 0 ? Arrays.copyOf(repetitions, size) : null,
                    definition > 0 ? Arrays.copyOf(definitions, size) : null, RLE.width(repetition),
                    RLE.width(definition), field.type() == DataType.DECIMAL);
        }
    }

    private record Scalar(Stripe stripe) implements Node {

        @Override
        public List<Stripe> stripes() {
            return List.of(stripe);
        }
    }

    private record Member(String name, Node node) {
    }

    private record Struct(String path, boolean optional, List<Member> members, List<Stripe> stripes) implements Node {
    }

    private record Sequence(String path, boolean optional, Node element) implements Node {

        @Override
        public List<Stripe> stripes() {
            return element.stripes();
        }
    }

    private record Mapping(String path, boolean optional, Node key, Node value, List<Stripe> stripes) implements Node {
    }
}
