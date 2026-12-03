package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.scan.Context;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link IcebergScan#rows}, the estimate a join planner orders by: the current
 * snapshot's {@code total-records} less its {@code total-position-deletes}, and none once equality deletes apply. The
 * Spark fixture's current snapshot holds 12 records and 2 position deletes.
 */
class RowsTests {

    private Path copy;

    @BeforeEach
    void setup(@TempDir final Path directory) throws URISyntaxException {
        copy = directory.resolve("spark");
        final var base = Path.of(Objects.requireNonNull(RowsTests.class.getResource("README.md")).toURI())
                .getParent();
        Tables.clone(base.resolve("spark_deletes"), copy);
    }

    private OptionalLong rows() {
        return ok(ok(new IcebergFormat().open(new LocalStorage(), Location.file(copy.toString()), Context.empty()))
                .rows());
    }

    /**
     * Set {@code key} of the current snapshot's summary to {@code value} in the current metadata, or remove it.
     */
    private void summary(final String key, final String value) throws IOException {
        final var path = copy.resolve("metadata/v4.metadata.json");
        final var text = Files.readString(path);
        final var json = ok(JSON.parse(text));
        @SuppressWarnings("unchecked")
        final var metadata = (Map<String, Object>) json;
        for (final var item : (List<?>) metadata.get("snapshots")) {
            @SuppressWarnings("unchecked")
            final var snapshot = (Map<String, Object>) item;
            if (Objects.equals(snapshot.get("snapshot-id"), metadata.get("current-snapshot-id"))) {
                @SuppressWarnings("unchecked")
                final var entries = (Map<String, Object>) snapshot.get("summary");
                if (value == null) {
                    entries.remove(key);
                } else {
                    entries.put(key, value);
                }
            }
        }
        Files.writeString(path, JSON.write(metadata));
    }

    @Test
    void testPositionDeletesAreSubtracted() {
        assertEquals(OptionalLong.of(10), rows());
    }

    @Test
    void testEqualityDeletesGiveNoEstimate() throws IOException {
        summary("total-equality-deletes", "1");
        assertEquals(OptionalLong.empty(), rows());
    }

    @Test
    void testNoRecordCountGivesNoEstimate() throws IOException {
        summary("total-records", null);
        assertEquals(OptionalLong.empty(), rows());
    }

    /**
     * A summary without delete counts (this library's own appends write none) is its records.
     */
    @Test
    void testNoDeleteCountsAreNoneSubtracted() throws IOException {
        summary("total-position-deletes", null);
        summary("total-equality-deletes", null);
        assertEquals(OptionalLong.of(12), rows());
    }
}
