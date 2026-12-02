package org.libdbm.bigdata.format.parquet.internal.schema;

import org.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;

import java.util.List;

/**
 * One node of the schema tree that {@link Tree#build} makes of the footer's flattened schema, without a link to its
 * parent.
 *
 * @param element  the schema element
 * @param index    the element's position in the flattened schema
 * @param children the child nodes, in schema order; empty for a leaf
 */
public record Node(SchemaElement element, int index, List<Node> children) {

    /**
     * Copies the children.
     *
     * @param element  the schema element
     * @param index    the element's position in the flattened schema
     * @param children the child nodes, in schema order
     */
    public Node {
        children = List.copyOf(children);
    }

    /**
     * Whether the node has no children: a column.
     *
     * @return true for a leaf
     */
    public boolean leaf() {
        return children.isEmpty();
    }
}
