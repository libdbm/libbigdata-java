package com.libdbm.bigdata.format.parquet.internal.writer;

import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnIndex;
import com.libdbm.bigdata.format.parquet.internal.thrift.OffsetIndex;

/**
 * A column chunk's page indexes, written after the row groups.
 *
 * @param values each data page's min, max and NULL count, or null when a page's bounds cannot be written
 * @param places each data page's offset, size and first row
 */
record Indexes(ColumnIndex values, OffsetIndex places) {
}
