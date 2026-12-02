package org.libdbm.bigdata.format.parquet.internal.schema;

import org.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import org.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Each column's key ({@link Tree#key}) and each node's levels, groups included, from one walk of the schema tree.
 * A reader builds it once per file; {@link Tree#levels} rebuilds and searches the tree
 * for each column, which is quadratic in the column count.
 *
 * @param paths  the key ({@link Tree#key}) of every column, in schema order
 * @param levels the maximum levels of each node below the root, by its position in the flattened schema
 */
public record Layout(List<String> paths, Map<Integer, Levels> levels) {

    /**
     * Copies the components.
     *
     * @param paths  the key of every column, in schema order
     * @param levels the maximum levels of each node below the root, by its position in the flattened schema
     */
    public Layout {
        paths = List.copyOf(paths);
        levels = Map.copyOf(levels);
    }

    /**
     * The layout of {@code elements}.
     *
     * @param elements the flattened schema, root first
     * @return the layout
     */
    public static Layout of(final List<SchemaElement> elements) {
        final var paths = new ArrayList<String>();
        final var levels = new HashMap<Integer, Levels>();
        walk(Tree.build(elements), List.of(), 0, 0, paths, levels);
        return new Layout(paths, levels);
    }

    private static void walk(final Node node, final List<String> prefix, final int definition, final int repetition,
                             final List<String> paths, final Map<Integer, Levels> levels) {
        for (final var child : node.children()) {
            final var path = Tree.segments(prefix, child);
            final var repeated = child.element().repetition() == Repetition.REPEATED;
            final var optional = child.element().repetition() == Repetition.OPTIONAL;
            final var deepest = definition + (repeated || optional ? 1 : 0);
            final var widest = repetition + (repeated ? 1 : 0);
            levels.put(child.index(), new Levels(deepest, widest));
            if (child.leaf()) {
                paths.add(Tree.key(path));
            } else {
                walk(child, path, deepest, widest, paths, levels);
            }
        }
    }

    /**
     * The maximum levels of the node at element {@code index}, a column or a group. Throws
     * {@link IllegalArgumentException} for the root or an index no node has.
     *
     * @param index the node's position in the flattened schema
     * @return its levels
     */
    public Levels levels(final int index) {
        final var found = levels.get(index);
        if (found == null) {
            throw new IllegalArgumentException("Column not found at index " + index);
        }
        return found;
    }
}
