package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The protocol check, fail closed. Reading or writing a table whose protocol needs a capability this library does not
 * honour would give plausible but wrong data, so anything outside the sets is refused.
 */
public final class Features {

    /**
     * The reader features understood under the table-features protocol (reader version 3): deletion vectors, column
     * mapping in name mode, {@code timestampNtz} and V2 checkpoints.
     */
    public static final Set<String> READER = Set.of("deletionVectors", "columnMapping", "timestampNtz", "v2Checkpoint");

    /**
     * The writer feature a table lists to hold {@code domainMetadata} actions.
     */
    public static final String DOMAINS = "domainMetadata";

    /**
     * The writer features understood under the table-features protocol (writer version 7). The writer keeps a
     * table's domains, which only {@code DeltaLog.commit} changes.
     */
    public static final Set<String> WRITER = Set.of("appendOnly", "invariants", "deletionVectors", "v2Checkpoint",
            DOMAINS);

    private Features() {
    }

    /**
     * Why this library cannot read a table of {@code protocol} whose properties are {@code configuration}. Reader
     * version 1 is plain Parquet; version 2 is column
     * mapping without a feature list, read in name mode, and with no mode (or mode {@code none}) it holds nothing
     * beyond version 1; version 3 lists its features, each of which must be in {@link #READER}; versions past 3 are
     * refused. A column mapping mode other than {@code name} and {@code none} ({@code id}) is refused whatever the
     * version.
     *
     * @param protocol      the table's protocol
     * @param configuration the table's properties
     * @return the reason, or empty when it can be read
     */
    public static Optional<String> reader(final Protocol protocol, final Map<String, String> configuration) {
        final var mode = configuration.get(Schemas.MODE);
        if (mode != null && !mode.equals("name") && !mode.equals("none")) {
            return Optional.of("unsupported column mapping mode \"" + mode + "\"");
        }
        if (protocol.reader() <= 2) {
            return Optional.empty();
        }
        if (protocol.reader() == 3) {
            return unknown("reader", protocol.readerFeatures(), READER);
        }
        return Optional.of("unsupported minReaderVersion " + protocol.reader());
    }

    /**
     * Why this library cannot write a table of {@code protocol}. Writer versions 1 and 2 (with {@code appendOnly} and
     * {@code invariants}, which the writer honours) are written; version 7 lists its features, each of which must be in
     * {@link #WRITER}; versions 3 to 6 imply CHECK constraints, change data feed, generated columns or column mapping
     * and are refused, as are versions past 7.
     *
     * @param protocol the table's protocol
     * @return the reason, or empty when it can be written
     */
    public static Optional<String> writer(final Protocol protocol) {
        if (protocol.writer() <= 2) {
            return Optional.empty();
        }
        if (protocol.writer() == 7) {
            return unknown("writer", protocol.writerFeatures(), WRITER);
        }
        return Optional.of("unsupported minWriterVersion " + protocol.writer());
    }

    /**
     * Whether {@code protocol} lists the writer feature {@code feature}, which only writer version 7 does.
     *
     * @param protocol the protocol
     * @param feature  the writer feature
     * @return whether it is listed
     */
    public static boolean lists(final Protocol protocol, final String feature) {
        return protocol.writer() == 7 && protocol.writerFeatures() != null
                && protocol.writerFeatures().contains(feature);
    }

    private static Optional<String> unknown(final String role, final List<String> features,
                                            final Set<String> supported) {
        if (features != null) {
            for (final var feature : features) {
                if (!supported.contains(feature)) {
                    return Optional.of("unsupported " + role + " feature \"" + feature + "\"");
                }
            }
        }
        return Optional.empty();
    }
}
