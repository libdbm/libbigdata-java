package org.libdbm.bigdata.storage.s3;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.iceberg.IcebergOptions;
import org.libdbm.bigdata.format.iceberg.IcebergWriter;
import org.libdbm.bigdata.format.iceberg.internal.Cache;
import org.libdbm.bigdata.format.iceberg.internal.Metadata;
import org.libdbm.bigdata.storage.Entry;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.MemoryStorage;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.libdbm.bigdata.sql.Results.ok;
import static org.libdbm.bigdata.storage.s3.FakeS3.at;

/**
 * The version tag and the whole-second times, on the in-process {@link FakeS3}: an object's {@code ETag} as its
 * {@link Entry#tag} from both {@code stat} and {@code list}, one time for one object whichever gives it, and the
 * Iceberg metadata cache telling a table recreated within one second from the one before by that tag.
 */
@Timeout(60)
class TagTests {

    private FakeS3 fake;
    private S3Storage storage;

    private static Table rows(final long... ids) {
        return ok(Table.rows("t", LongStream.of(ids).mapToObj(id -> Map.<String, Object>of("id", id)).toList()));
    }

    @BeforeEach
    void setup() {
        fake = new FakeS3();
        storage = fake.storage("http://store.test:9000", true, 2);
    }

    private Entry listed(final String prefix) {
        try (var entries = storage.list(at(prefix), true)) {
            return ok(entries.toList().getFirst());
        }
    }

    @Test
    void testStatAndListGiveAnObjectItsETagAsItsTag() {
        fake.put("p/a.bin", "hello".getBytes(StandardCharsets.UTF_8));
        final var tag = fake.objects().get("p/a.bin").tag();
        assertEquals(tag, ok(storage.stat(at("p/a.bin"))).orElseThrow().tag());
        assertEquals(tag, listed("p").tag());
        final var memory = new MemoryStorage();
        final var location = ok(Location.parse("mem://b/a.bin"));
        ok(memory.publish(location, new byte[]{1}));
        assertEquals("", ok(memory.stat(location)).orElseThrow().tag());
    }

    @Test
    void testStatAndListGiveAnObjectOneTimeInWholeSeconds() {
        // A listing time with milliseconds, which a HEAD of the same object drops, as MinIO's does.
        final var modified = Instant.parse("2026-11-23T10:15:30.636Z");
        fake.put("p/a.bin", new FakeS3.Stored(new byte[]{1, 2}, "\"t\"", modified));
        final var stat = ok(storage.stat(at("p/a.bin"))).orElseThrow();
        assertEquals(modified.truncatedTo(ChronoUnit.SECONDS), stat.modified());
        assertEquals(stat, listed("p"));
    }

    @Test
    void testATableRecreatedWithinASecondIsSeenAsNew() {
        final var root = at("t");
        ok(new IcebergWriter(IcebergOptions.defaults()).write(storage, root, rows(1, 2)));
        final var key = fake.objects().keySet().stream().filter(name -> name.endsWith(".metadata.json"))
                .findFirst().orElseThrow();
        final var first = fake.objects().get(key);
        final var cache = new Cache();
        final var uuid = Metadata.current(storage, root, cache).orElseThrow().json().get("table-uuid");
        // The table recreated in the same second: its first metadata file of the same size under the same name, with
        // another table's identifier, so only its ETag tells it from the one cached.
        final var text = new String(first.bytes(), StandardCharsets.UTF_8);
        final var other = new StringBuilder(uuid.toString()).reverse().toString();
        assertNotEquals(uuid, other);
        fake.put(key, text.replace(uuid.toString(), other).getBytes(StandardCharsets.UTF_8));
        final var second = fake.objects().get(key);
        fake.put(key, new FakeS3.Stored(second.bytes(), second.tag(), first.modified()));
        assertEquals(first.bytes().length, second.bytes().length);
        assertNotEquals(first.tag(), second.tag());
        assertEquals(other, Metadata.current(storage, root, cache).orElseThrow().json().get("table-uuid"));
    }

    @Test
    void testAnEntryOfAStorageWithNoTagHasAnEmptyOne() {
        final var location = ok(Location.parse("mem://b/a"));
        assertEquals(List.of("", ""), List.of(Entry.object(location, 1, Instant.EPOCH).tag(),
                Entry.directory(location, Instant.EPOCH).tag()));
    }
}
