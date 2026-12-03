package com.libdbm.bigdata.format.delta.internal;

import com.libdbm.bigdata.core.internal.Roaring;
import com.libdbm.bigdata.format.delta.DeltaLog.Vector;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A statement's deletion vectors packed into one {@code .bin} file ({@link Vectors.Pack}), each at its own offset
 * after the version byte, and a new pack begun before an offset would pass the protocol's {@code Int}, here with a
 * small limit; every vector reads back.
 */
@Timeout(60)
class PackTests {

    private static final Location ROOT = Location.parse("mem://b/t").value();

    private static Roaring rows(final long... positions) {
        final var bitmap = new Roaring();
        for (final var position : positions) {
            bitmap.add(position);
        }
        return bitmap;
    }

    private static List<Long> load(final MemoryStorage storage, final Vector vector) {
        return Vectors.load(storage, ROOT, vector, false, null).values().boxed().toList();
    }

    @Test
    void testAPackHoldsEachVectorAtItsOwnOffset() {
        final var storage = new MemoryStorage();
        final var written = new ArrayList<String>();
        final var pack = new Vectors.Pack(storage, ROOT, written);
        final var first = pack.add(rows(1, 2));
        final var second = pack.add(rows(7));
        final var third = pack.add(rows(3, 5, 9));
        assertTrue(written.isEmpty());
        final var location = pack.write();
        assertEquals(List.of(location.name()), written);
        assertEquals(1, first.offset());
        // Each vector is its 4-byte length, its payload and its 4-byte CRC.
        assertEquals(1 + 4 + first.size() + 4, second.offset());
        assertEquals(second.offset() + 4 + second.size() + 4, third.offset());
        assertEquals(first.path(), second.path());
        assertEquals(first.path(), third.path());
        assertEquals(List.of(1L, 2L), load(storage, first));
        assertEquals(List.of(7L), load(storage, second));
        assertEquals(List.of(3L, 5L, 9L), load(storage, third));
    }

    @Test
    void testAPackPastTheLimitIsWrittenAndAnotherBegun() {
        final var storage = new MemoryStorage();
        final var written = new ArrayList<String>();
        // A limit one vector passes: the second vector's offset would be past it.
        final var pack = new Vectors.Pack(storage, ROOT, written, 30);
        final var first = pack.add(rows(1, 2));
        assertTrue(1 + 4 + first.size() + 4 > 30);
        final var second = pack.add(rows(7));
        // The first pack was written when the second vector would have passed the limit.
        assertEquals(1, written.size());
        final var third = pack.add(rows(3));
        assertEquals(2, written.size());
        pack.write();
        assertEquals(3, written.size());
        assertEquals(List.of(1, 1, 1), List.of(first.offset(), second.offset(), third.offset()));
        assertNotEquals(first.path(), second.path());
        assertNotEquals(second.path(), third.path());
        assertEquals(List.of(1L, 2L), load(storage, first));
        assertEquals(List.of(7L), load(storage, second));
        assertEquals(List.of(3L), load(storage, third));
    }

    @Test
    void testAnOffsetAtTheLimitStaysInThePack() {
        final var storage = new MemoryStorage();
        final var written = new ArrayList<String>();
        final var size = new Vectors.Pack(storage, ROOT, new ArrayList<>()).add(rows(1)).size();
        // The second vector's offset is exactly the limit: it is still an Int, so the pack holds it.
        final var pack = new Vectors.Pack(storage, ROOT, written, 1 + 4 + size + 4);
        final var first = pack.add(rows(1));
        final var second = pack.add(rows(2));
        pack.write();
        assertEquals(1, written.size());
        assertEquals(first.path(), second.path());
        assertEquals(1 + 4 + size + 4, second.offset());
        assertEquals(List.of(2L), load(storage, second));
    }

    @Test
    void testAPackWithNoVectorWritesNothing() {
        final var storage = new MemoryStorage();
        final var written = new ArrayList<String>();
        assertNull(new Vectors.Pack(storage, ROOT, written).write());
        assertTrue(written.isEmpty());
        try (var entries = storage.list(ROOT, true)) {
            assertEquals(0, entries.count());
        }
    }
}
