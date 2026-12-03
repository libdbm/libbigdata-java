package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.storage.internal.Staging;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link Staging#discard}, the cleanup Delta and Iceberg share.
 */
class StagingTests {

    private static Location parsed(final String text) {
        return Location.parse(text).value();
    }

    @Test
    void testDiscardRemovesEveryStagedFileAndReportsNothing() {
        final var storage = new MemoryStorage();
        final var staged = List.of(parsed("mem://n/t/a.parquet"), parsed("mem://n/t/b.parquet"));
        for (final var location : staged) {
            assertTrue(storage.publish(location, new byte[]{1}).ok());
        }
        assertEquals(List.of(), Staging.discard(storage, staged));
        assertEquals(0, storage.used());
        // An absent file is already discarded.
        assertEquals(List.of(), Staging.discard(storage, staged));
    }

    @Test
    void testDiscardReportsEachFailureWithItsErrorAndCarriesOn() {
        final var stuck = parsed("mem://n/t/a.parquet");
        final var storage = new MemoryStorage((operation, location) -> location.equals(stuck)
                ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "busy"), false)) : Optional.empty());
        final var other = parsed("mem://n/t/b.parquet");
        assertTrue(storage.publish(other, new byte[]{1}).ok());
        assertEquals(List.of("mem://n/t/a.parquet (io: busy)"), Staging.discard(storage, List.of(stuck, other)));
        assertEquals(Optional.empty(), storage.stat(other).value());
    }

    @Test
    void testDiscardNeverThrows() {
        final var storage = new MemoryStorage((operation, location) -> {
            throw new IllegalStateException("broken store");
        });
        final var failed = Staging.discard(storage, List.of(parsed("mem://n/t/a.parquet")));
        assertEquals(1, failed.size());
        assertTrue(failed.getFirst().contains("broken store"), failed.getFirst());
    }
}
