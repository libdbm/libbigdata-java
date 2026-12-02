package org.libdbm.bigdata.format.parquet.internal.schema;

import org.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import org.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;

import java.util.ArrayList;
import java.util.List;

/**
 * The footer's flattened schema as a tree, and each column's levels and path. The
 * walks recurse, so a schema read from a file is walked only after the footer's checks have bounded its depth.
 */
public final class Tree {

    private Tree() {
    }

    /**
     * The tree of {@code elements}, rooted at the first. A group whose children run past the list keeps those it
     * has. Throws {@link IllegalArgumentException} for an empty list.
     *
     * @param elements the flattened schema, root first
     * @return the root node
     */
    public static Node build(final List<SchemaElement> elements) {
        if (elements.isEmpty()) {
            throw new IllegalArgumentException("Schema cannot be empty");
        }
        final var children = new ArrayList<Node>();
        build(elements, 1, elements.getFirst(), children);
        return new Node(elements.getFirst(), 0, children);
    }

    /**
     * Adds the children of {@code parent}, which start at {@code index}, to {@code out}; the index after them.
     */
    private static int build(final List<SchemaElement> elements, final int index, final SchemaElement parent,
                             final List<Node> out) {
        final var count = parent.children() == null ? 0 : parent.children();
        var next = index;
        for (var i = 0; i < count && next < elements.size(); i++) {
            final var element = elements.get(next);
            final var position = next;
            final var children = new ArrayList<Node>();
            next++;
            if (element.children() != null && element.children() > 0) {
                next = build(elements, next, element, children);
            }
            out.add(new Node(element, position, children));
        }
        return next;
    }

    /**
     * The levels of the column at element {@code column}: one definition level for each optional or repeated
     * element on its path below the root, and one repetition level for each repeated one. Throws
     * {@link IllegalArgumentException} when no node has that index.
     *
     * @param elements the flattened schema, root first
     * @param column   the column's position in {@code elements}
     * @return the column's levels
     */
    public static Levels levels(final List<SchemaElement> elements, final int column) {
        final var path = new ArrayList<Node>();
        if (!find(build(elements), column, path)) {
            throw new IllegalArgumentException("Column not found at index " + column);
        }
        var definition = 0;
        var repetition = 0;
        for (final var node : path) {
            final var kind = node.element().repetition();
            if (kind == Repetition.OPTIONAL) {
                definition++;
            }
            if (kind == Repetition.REPEATED) {
                repetition++;
                definition++;
            }
        }
        return new Levels(definition, repetition);
    }

    /**
     * Whether {@code index} is under {@code node}; if so, {@code path} holds the nodes below {@code node} to it.
     */
    private static boolean find(final Node node, final int index, final List<Node> path) {
        if (node.index() == index) {
            return true;
        }
        for (final var child : node.children()) {
            path.add(child);
            if (find(child, index, path)) {
                return true;
            }
            path.removeLast();
        }
        return false;
    }

    /**
     * The dotted path of every column, in schema order. A missing name is empty.
     *
     * @param elements the flattened schema, root first
     * @return the paths
     */
    public static List<String> paths(final List<SchemaElement> elements) {
        final var paths = new ArrayList<String>();
        walk(build(elements), List.of(), paths);
        return List.copyOf(paths);
    }

    private static void walk(final Node node, final List<String> prefix, final List<String> paths) {
        for (final var child : node.children()) {
            final var segments = segments(prefix, child);
            if (child.leaf()) {
                paths.add(key(segments));
            } else {
                walk(child, segments, paths);
            }
        }
    }

    /**
     * {@code prefix} with the name of {@code node} after it, a missing name empty.
     *
     * @param prefix the segments of the node's parent, none at the root
     * @param node   the node
     * @return the node's segments
     */
    public static List<String> segments(final List<String> prefix, final Node node) {
        final var out = new ArrayList<>(prefix);
        out.add(node.element().name() == null ? "" : node.element().name());
        return out;
    }

    /**
     * The key of the leaf column at {@code segments}, its path from the root. A top-level
     * column's key is its own name, so a flat file's columns keep their names; a nested leaf's is its segments, each
     * with {@code \} and {@code .} escaped, joined by {@code .} after a NUL. Keys never collide: a top-level column
     * named {@code a.b} and the field {@code b} of a struct {@code a} are two keys.
     *
     * @param segments the leaf's path, its top-level field first
     * @return the key
     */
    public static String key(final List<String> segments) {
        if (segments.size() == 1 && !segments.getFirst().startsWith("\0")) {
            return segments.getFirst();
        }
        final var out = new StringBuilder("\0");
        for (var i = 0; i < segments.size(); i++) {
            if (i > 0) {
                out.append('.');
            }
            out.append(segments.get(i).replace("\\", "\\\\").replace(".", "\\."));
        }
        return out.toString();
    }

    /**
     * The leaf {@code key} ({@link #key}) as a message names it, its segments joined by {@code .}.
     *
     * @param key the key
     * @return the name
     */
    public static String name(final String key) {
        if (!key.startsWith("\0")) {
            return key;
        }
        final var out = new StringBuilder();
        for (var i = 1; i < key.length(); i++) {
            final var c = key.charAt(i);
            if (c == '\\' && i + 1 < key.length()) {
                out.append(key.charAt(++i));
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }
}
