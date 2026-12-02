package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A list or set header.
 *
 * @param type   the elements' {@link TType}
 * @param length the number of elements, never more than the bytes left
 */
public record TList(int type, int length) {
}
