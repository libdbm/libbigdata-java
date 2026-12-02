package org.libdbm.bigdata.scan;

import org.libdbm.bigdata.core.RowFilter;
import org.libdbm.bigdata.core.internal.Limits;

import java.util.List;

/**
 * How {@link Scan#read} reads a whole source.
 *
 * @param maxRows    the most rows to read before failing with {@code Kind.LIMIT}; null for no cap
 * @param maxBytes   the most bytes of columns to hold before failing with {@code Kind.LIMIT}; null for no cap
 * @param projection the columns to read, in order; null for all
 * @param filter     rows to skip by statistics, best-effort; null for none
 * @param limit      the most rows to return; null for no limit
 */
public record ScanOptions(Long maxRows, Long maxBytes, List<String> projection, RowFilter filter, Integer limit) {

    /**
     * Copies the projection. Throws {@link IllegalArgumentException} for a negative limit.
     *
     * @param maxRows    the most rows to read; null for no cap
     * @param maxBytes   the most bytes to hold; null for no cap
     * @param projection the columns to read; null for all
     * @param filter     rows to skip by statistics; null for none
     * @param limit      the most rows to return; null for no limit
     */
    public ScanOptions {
        if (limit != null && limit < 0) {
            throw new IllegalArgumentException("A negative limit: " + limit);
        }
        projection = projection == null ? null : List.copyOf(projection);
    }

    /**
     * The library's caps ({@link Limits#ROWS} rows, {@link Limits#BYTES} bytes), every column, no filter and no
     * limit.
     *
     * @return the default options
     */
    public static ScanOptions defaults() {
        return new ScanOptions(Limits.ROWS, Limits.BYTES, null, null, null);
    }

    /**
     * A builder starting from {@link #defaults}.
     *
     * @return the builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builds {@link ScanOptions}, starting from the defaults.
     */
    public static final class Builder {

        private Long maxRows = Limits.ROWS;
        private Long maxBytes = Limits.BYTES;
        private List<String> projection;
        private RowFilter filter;
        private Integer limit;

        private Builder() {
        }

        /**
         * Sets the row cap.
         *
         * @param value the most rows to read; null for no cap
         * @return this builder
         */
        public Builder maxRows(final Long value) {
            maxRows = value;
            return this;
        }

        /**
         * Sets the byte cap.
         *
         * @param value the most bytes to hold; null for no cap
         * @return this builder
         */
        public Builder maxBytes(final Long value) {
            maxBytes = value;
            return this;
        }

        /**
         * Sets the projection.
         *
         * @param value the columns to read, in order; null for all
         * @return this builder
         */
        public Builder projection(final List<String> value) {
            projection = value;
            return this;
        }

        /**
         * Sets the pruning filter.
         *
         * @param value rows to skip by statistics; null for none
         * @return this builder
         */
        public Builder filter(final RowFilter value) {
            filter = value;
            return this;
        }

        /**
         * Sets the row limit.
         *
         * @param value the most rows to return; null for no limit
         * @return this builder
         */
        public Builder limit(final Integer value) {
            limit = value;
            return this;
        }

        /**
         * The options.
         *
         * @return the options as set
         */
        public ScanOptions build() {
            return new ScanOptions(maxRows, maxBytes, projection, filter, limit);
        }
    }
}
