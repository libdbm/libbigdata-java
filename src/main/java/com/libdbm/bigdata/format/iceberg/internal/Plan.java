package com.libdbm.bigdata.format.iceberg.internal;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The records of an Iceberg scan plan as the manifest list and the manifests hold them: a manifest file, a manifest
 * entry, and the data or delete file it lists, with values in core's forms ({@code Long}, {@code Double}), never the
 * Avro decoder's {@code Integer} or {@code Float}.
 */
public final class Plan {

    /**
     * A manifest entry's status: a file an earlier snapshot added, carried.
     */
    public static final int EXISTING = 0;

    /**
     * A manifest entry's status: a file this manifest's snapshot added.
     */
    public static final int ADDED = 1;

    /**
     * A manifest entry's status: a file this manifest's snapshot removed.
     */
    public static final int DELETED = 2;

    /**
     * A file's or manifest's content: data.
     */
    public static final int DATA = 0;

    /**
     * A file's content: position deletes (for a manifest, any deletes).
     */
    public static final int POSITION = 1;

    /**
     * A file's content: equality deletes.
     */
    public static final int EQUALITY = 2;

    private Plan() {
    }

    /**
     * The manifest list's summary of one partition field over a manifest's files.
     *
     * @param nulls whether any file's value is NULL
     * @param nans  whether any file's value is NaN, or null when unknown
     * @param lower the lowest value in Iceberg's single-value binary form, or null
     * @param upper the highest value in that form, or null
     */
    public record Summary(boolean nulls, Boolean nans, byte[] lower, byte[] upper) {
    }

    /**
     * One record of a manifest list. A version 1 list has no content or sequence numbers (both 0 here) and may
     * omit the counts (null here).
     *
     * @param path       the manifest's path as recorded
     * @param length     the manifest's length in bytes
     * @param spec       the id of the partition spec its entries were written under
     * @param content    {@link #DATA} or {@link #POSITION} (any deletes)
     * @param sequence   the sequence number of the snapshot that added it, which its entries inherit
     * @param minimum    the lowest data sequence number of its live entries
     * @param snapshot   the id of the snapshot that added it
     * @param added      the count of its ADDED entries, or null
     * @param existing   the count of its EXISTING entries, or null
     * @param deleted    the count of its DELETED entries, or null
     * @param rows       the rows of its ADDED files, or null
     * @param kept       the rows of its EXISTING files, or null
     * @param removed    the rows of its DELETED files, or null
     * @param partitions one summary per partition field, or null
     * @param key        the encryption key metadata, or null
     * @param first      the version 3 {@code first_row_id}, or null
     */
    public record Manifest(String path, long length, int spec, int content, long sequence, long minimum,
                           long snapshot, Integer added, Integer existing, Integer deleted, Long rows, Long kept,
                           Long removed,
                           List<Summary> partitions, byte[] key, Long first) {

        /**
         * The record, its summaries copied.
         *
         * @param path       the manifest's path as recorded
         * @param length     the manifest's length in bytes
         * @param spec       the id of the partition spec its entries were written under
         * @param content    {@link #DATA} or {@link #POSITION}
         * @param sequence   the sequence number of the snapshot that added it
         * @param minimum    the lowest data sequence number of its live entries
         * @param snapshot   the id of the snapshot that added it
         * @param added      the count of its ADDED entries, or null
         * @param existing   the count of its EXISTING entries, or null
         * @param deleted    the count of its DELETED entries, or null
         * @param rows       the rows of its ADDED files, or null
         * @param kept       the rows of its EXISTING files, or null
         * @param removed    the rows of its DELETED files, or null
         * @param partitions one summary per partition field, or null
         * @param key        the encryption key metadata, or null
         * @param first      the version 3 {@code first_row_id}, or null
         */
        public Manifest {
            partitions = partitions == null ? null : List.copyOf(partitions);
        }
    }

    /**
     * The data or delete file a manifest entry lists. A map or list the file omits is null, which a reader keeps
     * apart from an empty one (missing statistics keep a file under pruning).
     *
     * @param content    {@link #DATA}, {@link #POSITION} or {@link #EQUALITY}
     * @param path       the file's path as recorded
     * @param format     the file format as recorded ({@code PARQUET}, {@code ORC}, {@code AVRO}, {@code PUFFIN})
     * @param partition  the partition values by partition field name, in core's forms (NULL values kept)
     * @param records    the file's row count
     * @param size       the file's size in bytes
     * @param sizes      the column sizes by field id, or null
     * @param values     the value counts by field id, or null
     * @param nulls      the NULL counts by field id, or null
     * @param nans       the NaN counts by field id, or null
     * @param lower      the lower bounds by field id, in Iceberg's single-value binary form, or null
     * @param upper      the upper bounds by field id, likewise, or null
     * @param key        the encryption key metadata, or null
     * @param splits     the split offsets, or null
     * @param equality   an equality delete's field ids, or null
     * @param order      the sort order id, or null
     * @param referenced the data file a position delete file or deletion vector applies to, or null
     * @param first      the version 3 {@code first_row_id}, or null
     * @param offset     the version 3 {@code content_offset} of a deletion vector's blob, or null
     * @param length     the version 3 {@code content_size_in_bytes} of that blob, or null
     */
    public record DataFile(int content, String path, String format, Map<String, Object> partition, long records,
                           long size, Map<Integer, Long> sizes, Map<Integer, Long> values, Map<Integer, Long> nulls,
                           Map<Integer, Long> nans, Map<Integer, byte[]> lower, Map<Integer, byte[]> upper, byte[] key,
                           List<Long> splits, List<Integer> equality, Integer order, String referenced, Long first,
                           Long offset,
                           Long length) {

        /**
         * The record, its maps and lists copied unmodifiable (the partition's NULL values kept).
         *
         * @param content    {@link #DATA}, {@link #POSITION} or {@link #EQUALITY}
         * @param path       the file's path as recorded
         * @param format     the file format as recorded
         * @param partition  the partition values by partition field name
         * @param records    the file's row count
         * @param size       the file's size in bytes
         * @param sizes      the column sizes by field id, or null
         * @param values     the value counts by field id, or null
         * @param nulls      the NULL counts by field id, or null
         * @param nans       the NaN counts by field id, or null
         * @param lower      the lower bounds by field id, or null
         * @param upper      the upper bounds by field id, or null
         * @param key        the encryption key metadata, or null
         * @param splits     the split offsets, or null
         * @param equality   an equality delete's field ids, or null
         * @param order      the sort order id, or null
         * @param referenced the data file a position delete file applies to, or null
         * @param first      the version 3 {@code first_row_id}, or null
         * @param offset     the version 3 {@code content_offset}, or null
         * @param length     the version 3 {@code content_size_in_bytes}, or null
         */
        public DataFile {
            partition = Collections.unmodifiableMap(new LinkedHashMap<>(partition));
            sizes = copy(sizes);
            values = copy(values);
            nulls = copy(nulls);
            nans = copy(nans);
            lower = copy(lower);
            upper = copy(upper);
            splits = splits == null ? null : List.copyOf(splits);
            equality = equality == null ? null : List.copyOf(equality);
        }

        private static <V> Map<Integer, V> copy(final Map<Integer, V> map) {
            return map == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(map));
        }

        private static long length(final Map<Integer, byte[]> bounds) {
            return bounds == null ? 0 : bounds.values().stream().mapToLong(bytes -> bytes.length).sum();
        }

        private static long count(final Map<Integer, ?> map) {
            return map == null ? 0 : map.size();
        }

        private static long count(final List<?> list) {
            return list == null ? 0 : list.size();
        }

        /**
         * The bytes this record holds in memory, about: its fields and path, its partition's
         * values, a delete's own fields, each count and bound with its bytes, the split offsets, the equality ids and
         * the key. What a plan charges a planned file ({@link Planner.File#size}) and a cache a decoded manifest.
         *
         * @return the bytes
         */
        public long memory() {
            return 80L + path.length() + 64L * partition.size() + (content == DATA ? 0 : 96)
                    + 2L * (length(lower) + length(upper)) + 16L * (count(sizes) + count(values) + count(nulls)
                    + count(nans) + count(lower) + count(upper)) + 8L * (count(splits) + count(equality))
                    + (key == null ? 0 : key.length);
        }
    }

    /**
     * One record of a manifest. Read, the sequence numbers are explicit: an entry that recorded none inherits its
     * manifest's. Written, null leaves one to inherit the sequence number of the manifest it is listed under.
     *
     * @param status   {@link #EXISTING}, {@link #ADDED} or {@link #DELETED}
     * @param snapshot the id of the snapshot that added or removed the file, or null to inherit the manifest's
     * @param sequence the file's data sequence number, or null to inherit
     * @param files    the file's file sequence number, or null to inherit
     * @param file     the file
     */
    public record Entry(int status, Long snapshot, Long sequence, Long files, DataFile file) {
    }
}
