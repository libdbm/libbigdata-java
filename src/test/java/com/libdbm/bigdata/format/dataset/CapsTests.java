package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.Formats;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ServiceConfigurationError;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Caps, options and the registry: each file is read against what is left of the caps; {@code concurrency} and
 * {@code ahead} are bounded; the installed registry is found when first used, a broken provider is an Err, and it is
 * found once.
 */
@Timeout(60)
class CapsTests {

    /**
     * Four files of 100 rows of {@code id} and {@code v}, each in 10 row groups of 10, below {@code root}.
     */
    private static StreamingTests.Watched files(final Location root) {
        final var storage = new StreamingTests.Watched(location -> 0);
        final var writer = new ParquetWriter(ParquetOptions.builder().rows(10).build());
        for (var i = 0; i < 4; i++) {
            ok(writer.write(storage.inner, ok(root.child("f" + i + ".parquet")), DiscoveryTests.ids(LongStream
                    .range(100L * i, 100L * (i + 1)).toArray())));
        }
        return storage;
    }

    /**
     * The column chunks a capped read of {@code root} decodes, its Err checked against {@code message}.
     */
    private static long decoded(final StreamingTests.Watched storage, final Location root, final ScanOptions scan,
            final String message) {
        final var counters = new Counters();
        counters.measure(() -> failsWith(DiscoveryTests.READER.read(storage, root, scan), Kind.LIMIT, message));
        return counters.columns.get();
    }

    /**
     * A row cap of 250 over four files of 100 rows stops within the third file, which is read against the 50 rows
     * left rather than whole against the cap of 250 (60 column chunks decoded); the message names the dataset's
     * cap.
     */
    @Test
    void testEachFileIsReadAgainstWhatIsLeftOfTheRowCap() {
        final var root = ok(Location.parse("mem://b/rows"));
        final var storage = files(root);
        final var columns = decoded(storage, root, ScanOptions.builder().maxRows(250L).build(),
                "dataset exceeds maxRows=250; pass ScanOptions.builder().maxRows(null) to allow it");
        assertTrue(columns <= 52, columns + " column chunks decoded");
    }

    /**
     * The byte cap likewise, against the bytes left.
     */
    @Test
    void testEachFileIsReadAgainstWhatIsLeftOfTheByteCap() {
        final var root = ok(Location.parse("mem://b/bytes"));
        final var storage = files(root);
        final var one = ok(DiscoveryTests.READER.read(storage, ok(root.child("f0.parquet")), ScanOptions.defaults()))
                .memory();
        final var cap = (long) (2.5 * one * 2);
        final var columns = decoded(storage, root, ScanOptions.builder().maxBytes(cap).build(),
                "dataset exceeds maxBytes=" + cap + "; pass ScanOptions.builder().maxBytes(null) to allow it");
        assertTrue(columns <= 52, columns + " column chunks decoded");
    }

    /**
     * {@code concurrency} is at most {@link DatasetOptions#CONCURRENCY} (64) and {@code ahead} at most {@link
     * DatasetOptions#CEILING} (256 MiB), INVALID past them.
     */
    @Test
    void testConcurrencyAndTheReadAheadAreBounded() {
        assertEquals(64, DatasetOptions.CONCURRENCY);
        assertEquals(256L << 20, DatasetOptions.CEILING);
        ok(DatasetOptions.builder().concurrency(64).ahead(256L << 20).build().check());
        failsWith(DatasetOptions.builder().concurrency(65).build().check(), Kind.INVALID,
                "DatasetOptions.concurrency must be at most 64 (got 65)");
        failsWith(DatasetOptions.builder().ahead((256L << 20) + 1).build().check(), Kind.INVALID,
                "DatasetOptions.ahead must be at most 268435456 (got 268435457)");
        final var storage = new StreamingTests.Watched(location -> 0);
        failsWith(new DatasetReader(DatasetOptions.builder().concurrency(1000).build()).read(storage,
                ok(Location.parse("mem://b/none")), ScanOptions.defaults()), Kind.INVALID, "at most 64");
    }

    /**
     * The installed registry is found when first used, not when {@link DatasetOptions} is loaded, and a provider
     * that fails to load is an Err of the options' check, leaving the class usable.
     */
    @Test
    void testABrokenProviderIsAnErr() {
        final var reason = "com.libdbm.bigdata.scan.Format: Provider x not found";
        failsWith(DatasetOptions.load(() -> {
            throw new ServiceConfigurationError(reason);
        }), Kind.INVALID, "The installed formats cannot be loaded: " + reason);
        ok(DatasetOptions.defaults().check());
        assertEquals(Formats.installed().names(), DatasetOptions.defaults().formats().names());
    }

    /**
     * The installed registry is loaded once and shared, so a generic read does not run the service loader.
     */
    @Test
    void testTheInstalledRegistryIsLoadedOnce() {
        assertSame(Formats.installed(), Formats.installed());
        assertSame(Formats.installed(), DatasetOptions.defaults().formats());
    }
}
