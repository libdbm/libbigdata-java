package com.libdbm.bigdata.format.parquet.internal.reader;

import java.util.Map;

/**
 * What a page index leaves of one row group: the rows a read keeps, and for each projected
 * column the data pages it passes over and the rows of the pages it reads.
 *
 * @param kept    the rows kept, a strict part of the group's
 * @param skipped each column's data pages passed over: each one's stored bytes by its file offset
 * @param pages   each column's pages read, each its first row and the row after its last, in order
 */
record Pruned(Ranges kept, Map<String, Map<Long, Integer>> skipped, Map<String, Ranges> pages) {
}
