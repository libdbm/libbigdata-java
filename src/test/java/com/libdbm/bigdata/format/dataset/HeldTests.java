package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.READER;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.ids;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.parquet;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Held inputs and changed files: a stream that ends or fails leaves no input open, closed or not ({@code
 * AbandonedTests} covers a stream dropped part way); a file rewritten after the schema pass read its footer is a
 * CONFLICT naming it.
 */
@Timeout(60)
class HeldTests {

    /**
     * A reader of {@code concurrency}.
     */
    private static DatasetReader reader(final int concurrency) {
        return new DatasetReader(DatasetOptions.builder().concurrency(concurrency).build());
    }

    /**
     * A stream read to its end leaves no input open, never closed.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testAStreamReadToItsEndLeavesNoInputOpen(final int concurrency) {
        final var storage = StreamingTests.watched(false);
        final var iterator = reader(concurrency).batches(storage, StreamingTests.ROOT, 10, ScanOptions.defaults())
                .iterator();
        var count = 0;
        while (iterator.hasNext()) {
            ok(iterator.next());
            count++;
        }
        assertEquals(StreamingTests.FILES, count);
        assertEquals(0, storage.live.get(), storage.live + " inputs open");
    }

    /**
     * A stream ended by a file's Err part way leaves no input open, never closed; files past the 64 KiB tail, so
     * their rows are read after the pass.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void testAStreamEndedByAnErrLeavesNoInputOpen(final int concurrency) {
        final var storage = new StreamingTests.Watched(location -> 0);
        final var root = ok(Location.parse("mem://b/held"));
        for (var i = 0; i < 12; i++) {
            parquet(storage.inner, ok(root.child("f%02d.parquet".formatted(i))), ids(LongStream.range(0, 20_000)
                    .toArray()));
        }
        final var iterator = reader(concurrency).batches(storage, root, 20_000, ScanOptions.defaults()).iterator();
        ok(iterator.next());
        storage.broken.add("f05.parquet");
        var last = iterator.next();
        while (last.ok() && iterator.hasNext()) {
            last = iterator.next();
        }
        assertFalse(last.ok(), "the stream ends with the broken file's Err");
        assertEquals(0, storage.live.get(), storage.live + " inputs open");
        assertFalse(iterator.hasNext());
    }

    /**
     * A file rewritten in place after the schema pass kept its footer (the 70th of 70, each file opened again when it
     * is read) is a CONFLICT naming it when the stream reaches it, so its old footer never reads the new file; the
     * files before it read as they were.
     */
    @Test
    void testAFileRewrittenAfterTheListingIsAConflict() {
        final var storage = new StreamingTests.Watched(location -> 0);
        final var root = ok(Location.parse("mem://b/changed"));
        for (var i = 0; i < 70; i++) {
            parquet(storage.inner, ok(root.child("f%03d.parquet".formatted(i))), ids(i));
        }
        final var last = ok(root.child("f069.parquet"));
        try (var stream = READER.batches(storage, root, 10, ScanOptions.defaults())) {
            final var iterator = stream.iterator();
            assertEquals(List.of(0L), values(ok(iterator.next()), "id"));
            ok(storage.inner.delete(last));
            parquet(storage.inner, last, ids(LongStream.range(0, 50).toArray()));
            var count = 1;
            var result = iterator.next();
            while (result.ok() && iterator.hasNext()) {
                count++;
                result = iterator.next();
            }
            assertEquals(69, count);
            failsWith(result, Kind.CONFLICT, "Parquet file " + last + " changed since it was listed");
        }
    }
}
