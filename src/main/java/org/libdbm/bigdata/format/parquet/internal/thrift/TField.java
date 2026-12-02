package org.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A field header read from a struct, without the name the wire does not carry.
 *
 * @param type the field's {@link TType}, {@link TType#STOP} after the last field
 * @param id   the field id
 */
public record TField(int type, int id) {
}
