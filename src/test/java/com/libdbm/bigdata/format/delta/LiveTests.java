package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.format.delta.internal.Live;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * A data file's live rows ({@link Live}): a batch the
 * deletion vector deletes no row of is passed through with its positions a span, no list kept; a batch it deletes rows
 * of keeps the rest at their positions. And a data file opened once a read, the footer parsed from the file the read
 * then reads, through the whole read, the batches, a projection and filter, and a concurrent read.
 */
@Timeout(60)
class LiveTests {

    private static final Schema SCHEMA = new Schema(List.of(Field.of("id", DataType.INT64)));

    private static final Location ROOT = Location.parse("mem://b/t").value();

    /**
     * A batch of the ids {@code from} up to {@code to}.
     */
    private static Table batch(final long from, final long to) {
        final var rows = new ArrayList<Map<String, Object>>();
        LongStream.range(from, to).forEach(id -> rows.add(Map.of("id", id)));
        return ok(Table.rows("t", rows, SCHEMA));
    }

    private static Roaring deleted(final long... positions) {
        final var bitmap = new Roaring();
        for (final var position : positions) {
            bitmap.add(position);
        }
        return bitmap;
    }

    /**
     * The ids of {@code live}'s rows and the position of each, as pairs.
     */
    private static List<List<Long>> pairs(final Live live) {
        final var out = new ArrayList<List<Long>>();
        for (var i = 0; i < live.rows().size(); i++) {
            out.add(List.of((Long) live.rows().row(i).get("id"), live.position(i)));
        }
        return out;
    }

    /**
     * The table at {@code ROOT}, read {@code concurrency} files at once.
     */
    private static Result<Table, ErrorDetails> read(final MemoryStorage storage, final int concurrency,
            final ScanOptions scan) {
        return new DeltaReader(DeltaOptions.builder().concurrency(concurrency).build()).read(storage, ROOT, scan);
    }

    @Test
    void testABatchTheVectorDoesNotTouchIsPassedThroughWithASpan() {
        final var batch = batch(10, 14);
        final var live = Live.of(batch, deleted(5, 14), 10);
        assertSame(batch, live.rows());
        assertNull(live.kept());
        assertEquals(List.of(List.of(10L, 10L), List.of(11L, 11L), List.of(12L, 12L), List.of(13L, 13L)),
                pairs(live));
    }

    @Test
    void testAFileWithoutAVectorIsASpan() {
        final var batch = batch(0, 3);
        final var live = Live.of(batch, new Roaring(), 0);
        assertSame(batch, live.rows());
        assertNull(live.kept());
    }

    @Test
    void testABatchWithDeletedRowsKeepsTheRestAtTheirPositions() {
        final var live = Live.of(batch(10, 15), deleted(11, 13), 10);
        assertEquals(List.of(List.of(10L, 10L), List.of(12L, 12L), List.of(14L, 14L)), pairs(live));
        // The first and the last rows deleted.
        assertEquals(List.of(List.of(11L, 11L), List.of(12L, 12L)), pairs(Live.of(batch(10, 14), deleted(10, 13),
                10)));
    }

    @Test
    void testABatchWithEveryRowDeletedHasNoRows() {
        assertEquals(0, Live.of(batch(0, 3), deleted(0, 1, 2), 0).rows().size());
    }

    @Test
    void testRowsReshapedKeepTheirPositions() {
        final var live = Live.of(batch(0, 4), deleted(1), 0);
        final var reshaped = live.with(batch(100, 103));
        assertEquals(List.of(List.of(100L, 0L), List.of(101L, 2L), List.of(102L, 3L)), pairs(reshaped));
    }

    @Test
    void testEachDataFileIsOpenedOnceARead() {
        final var opens = new ConcurrentHashMap<String, AtomicLong>();
        final var on = new AtomicBoolean();
        final var storage = new MemoryStorage((operation, location) -> {
            if (on.get() && operation == Fault.Operation.OPEN && location.name().startsWith("part-")) {
                opens.computeIfAbsent(location.name(), key -> new AtomicLong()).incrementAndGet();
            }
            return Optional.empty();
        });
        for (var file = 0L; file < 3; file++) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(storage, ROOT, batch(file * 10, file * 10 + 10)));
        }
        VectorRuleTests.vectors(storage, ROOT);
        ok(DeleteTests.mutations(storage, ROOT).delete(DeleteTests.id(id -> id % 10 == 3), null));
        // The filter is a pruning hint: every file may hold a match, so each is read.
        final var filtered = ScanOptions.builder().projection(List.of("id")).filter(RowFilter.compare("id",
                FilterOp.GE, 5L)).build();
        final var reads = List.<Runnable>of(
                () -> assertEquals(27, ok(read(storage, 1, ScanOptions.defaults())).size()),
                () -> assertEquals(27, ok(read(storage, 4, ScanOptions.defaults())).size()),
                () -> assertEquals(27, ok(read(storage, 1, filtered)).size()),
                () -> {
                    try (var batches = new DeltaReader(DeltaOptions.defaults()).batches(storage, ROOT, 4,
                            filtered)) {
                        assertEquals(27, batches.mapToLong(batch -> ok(batch).size()).sum());
                    }
                });
        for (final var read : reads) {
            opens.clear();
            on.set(true);
            read.run();
            on.set(false);
            assertEquals(3, opens.size(), opens.toString());
            assertEquals(3, opens.values().stream().mapToLong(AtomicLong::get).sum(), opens.toString());
        }
    }
}
