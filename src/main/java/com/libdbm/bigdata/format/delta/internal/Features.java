package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.format.delta.DeltaLog.Protocol;

import java.util.ArrayList;
import java.util.LinkedHashSet;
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
     * The feature, reader and writer, a table lists to hold a {@code timestamp_ntz} column.
     */
    public static final String NTZ = "timestampNtz";

    /**
     * The writer feature a table lists to hold {@code domainMetadata} actions.
     */
    public static final String DOMAINS = "domainMetadata";

    /**
     * The writer features understood under the table-features protocol (writer version 7). The writer keeps a
     * table's domains, which only {@code DeltaLog.commit} changes, writes a {@code timestamp_ntz} column's data
     * files not adjusted to UTC, and a table that maps its columns by name by their physical names.
     */
    public static final Set<String> WRITER = Set.of("appendOnly", "invariants", "deletionVectors", "v2Checkpoint",
            "columnMapping", NTZ, DOMAINS);

    // The features that are reader features as well as writer features.
    private static final Set<String> BOTH = Set.of("columnMapping", "deletionVectors", "timestampNtz", "typeWidening",
            "v2Checkpoint", "vacuumProtocolCheck");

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

    /**
     * Whether {@code protocol} lists {@code feature} as both a reader and a writer feature.
     *
     * @param protocol the protocol
     * @param feature  the feature
     * @return whether it lists both
     */
    public static boolean has(final Protocol protocol, final String feature) {
        return protocol.reader() >= 3 && protocol.readerFeatures() != null
                && protocol.readerFeatures().contains(feature) && lists(protocol, feature);
    }

    /**
     * Whether {@code protocol} has the writer feature {@code feature}: listed, under writer version 7, or implied by an
     * older writer version (reader version 2 is {@code columnMapping}).
     *
     * @param protocol the protocol
     * @param feature  the writer feature
     * @return whether it has it
     */
    public static boolean holds(final Protocol protocol, final String feature) {
        if (protocol.writer() >= 7) {
            return lists(protocol, feature);
        }
        return implied(protocol.writer()).contains(feature) || feature.equals("columnMapping")
                && protocol.reader() == 2;
    }

    /**
     * {@code protocol} raised to reader version 3 and writer version 7, with {@code feature}, when not null, added: to
     * the writer list, and to the reader list too when it is a reader feature. The features it lists are kept, those
     * its older versions implied are listed (column mapping for reader version 2; {@code appendOnly} and
     * {@code invariants} for writer version 2, and so on), as the Delta protocol requires.
     *
     * @param protocol the protocol
     * @param feature  the feature, or null to raise the versions alone
     * @return the raised protocol
     */
    public static Protocol raised(final Protocol protocol, final String feature) {
        final var readers = new LinkedHashSet<String>(protocol.reader() >= 3 && protocol.readerFeatures() != null
                ? protocol.readerFeatures() : protocol.reader() >= 2 ? List.of("columnMapping") : List.of());
        final var writers = new LinkedHashSet<String>(protocol.writer() >= 7 && protocol.writerFeatures() != null
                ? protocol.writerFeatures() : implied(protocol.writer()));
        if (feature != null && BOTH.contains(feature)) {
            readers.add(feature);
        }
        if (feature != null) {
            writers.add(feature);
        }
        return new Protocol(3, 7, List.copyOf(readers), List.copyOf(writers));
    }

    /**
     * The writer features a writer version below 7 implies, as the Delta protocol lists them: those of it and of
     * every version below it.
     *
     * @param writer the writer version
     * @return the features
     */
    public static List<String> implied(final int writer) {
        final var out = new ArrayList<String>();
        if (writer >= 2) {
            out.addAll(List.of("appendOnly", "invariants"));
        }
        if (writer >= 3) {
            out.add("checkConstraints");
        }
        if (writer >= 4) {
            out.addAll(List.of("changeDataFeed", "generatedColumns"));
        }
        if (writer >= 5) {
            out.add("columnMapping");
        }
        if (writer >= 6) {
            out.add("identityColumns");
        }
        return out;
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
