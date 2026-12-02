package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * A map header.
 *
 * @param key    the keys' {@link TType}
 * @param value  the values' {@link TType}
 * @param length the number of entries, never more than the bytes left
 */
public record TMap(int key, int value, int length) {
}
