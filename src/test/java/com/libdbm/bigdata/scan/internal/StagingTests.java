package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVWriter;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Staging}, the storage a transaction writes a file through, and {@link FileParticipant}, which commits or
 * aborts the write, on local and in-memory storage, as Dart's {@code participant_test.dart} has them.
 */
class StagingTests {

    @TempDir
    private Path directory;

    private final List<Prepared> staged = new ArrayList<>();

    private record Setup(Storage storage, Location location, Staging staging) {
    }

    private Setup setup(final String kind) {
        staged.clear();
        final Storage storage = kind.equals("local") ? new LocalStorage() : new MemoryStorage();
        final var location = kind.equals("local") ? Location.file(directory.resolve("out.csv").toString())
                : ok(Location.parse("mem://bucket/out.csv"));
        return new Setup(storage, location, new Staging(storage, "tx1", () -> staged, staged::add));
    }

    private static Table rows(final long... values) {
        final var list = new ArrayList<Map<String, Object>>();
        for (final var value : values) {
            list.add(Map.of("n", value));
        }
        return ok(Table.rows("t", list, new Schema(List.of(Field.of("n", DataType.INT64, false)))));
    }

    private static void write(final Storage storage, final Location location, final Table table) {
        ok(new CSVWriter(CSVOptions.defaults()).write(storage, location, table));
    }

    private static String text(final Storage storage, final Location location) {
        final var input = ok(storage.open(location));
        try {
            return new String(ok(input.read(0, (int) input.length())), StandardCharsets.UTF_8);
        } finally {
            input.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"local", "memory"})
    void testALaterWriteReplacesTheTransactionsDraft(final String kind) throws NoSuchAlgorithmException {
        final var setup = setup(kind);
        final var pins = new Pins();
        final var staging = pins.staging(setup.storage());
        write(staging, setup.location(), rows(1));
        write(staging, setup.location(), rows(2));
        assertEquals(1, pins.drafts().size());
        // The token describes the later content, which the staged object holds.
        final var prepared = pins.drafts().getFirst().prepared();
        final var bytes = text(setup.storage(), prepared.staged()).getBytes(StandardCharsets.UTF_8);
        assertEquals(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)), prepared.token()
                .get("sha256"));
        assertEquals("n\n2", text(staging, setup.location()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"local", "memory"})
    void testACommittedWriteReadsAsItsLocation(final String kind) {
        final var setup = setup(kind);
        // A commit that moved the staged object between a look and the open: the staging reads the location.
        write(setup.staging(), setup.location(), rows(1, 2));
        ok(staged.getFirst().commit());
        assertEquals("n\n1\n2", text(setup.staging(), setup.location()));
        assertEquals(setup.location(), ok(setup.staging().stat(setup.location())).orElseThrow().location());
    }

    @ParameterizedTest
    @ValueSource(strings = {"local", "memory"})
    void testAWriteThroughTheStagingIsStaged(final String kind) {
        final var setup = setup(kind);
        write(setup.staging(), setup.location(), rows(1, 2));
        assertEquals(1, staged.size());
        assertTrue(ok(setup.storage().stat(setup.location())).isEmpty());
        // The staging reads the staged object as the file, and lists it under its own name.
        assertEquals("n\n1\n2", text(setup.staging(), setup.location()));
        assertEquals(setup.location(), ok(setup.staging().stat(setup.location())).orElseThrow().location());
        try (var listed = setup.staging().list(setup.location().parent())) {
            assertTrue(listed.map(result -> ok(result).location()).toList().contains(setup.location()));
        }
        final var participant = new FileParticipant(setup.storage(), staged.getFirst());
        assertEquals(setup.location().toString(), participant.key());
        assertEquals("file", participant.record().get("kind"));
        ok(participant.prepare());
        assertFalse(ok(participant.committed()));
        ok(participant.commit());
        ok(participant.commit());
        assertTrue(ok(participant.committed()));
        assertEquals("n\n1\n2", text(setup.storage(), setup.location()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"local", "memory"})
    void testADeleteOfAStagedFileIsRefused(final String kind) {
        final var setup = setup(kind);
        // The staging has no staged delete: it keeps the staged write, which it still reads and commits.
        write(setup.staging(), setup.location(), rows(1));
        failsWith(setup.staging().delete(setup.location()), Kind.UNSUPPORTED);
        assertEquals("n\n1", text(setup.staging(), setup.location()));
        assertTrue(ok(setup.storage().stat(staged.getFirst().staged())).isPresent());
    }

    @ParameterizedTest
    @ValueSource(strings = {"local", "memory"})
    void testAMissingStagedFileVotesNo(final String kind) {
        final var setup = setup(kind);
        write(setup.staging(), setup.location(), rows(1));
        ok(setup.storage().delete(staged.getFirst().staged()));
        failsWith(new FileParticipant(setup.storage(), staged.getFirst()).prepare(), Kind.MISSING, "is gone");
    }

    @ParameterizedTest
    @ValueSource(strings = {"local", "memory"})
    void testAFileAbortDeletesTheStagedObject(final String kind) {
        final var setup = setup(kind);
        ok(setup.storage().publish(setup.location(), "before".getBytes(StandardCharsets.UTF_8)));
        write(setup.staging(), setup.location(), rows(1));
        final var participant = new FileParticipant(setup.storage(), staged.getFirst());
        ok(participant.prepare());
        ok(participant.abort());
        ok(participant.abort());
        assertTrue(ok(setup.storage().stat(staged.getFirst().staged())).isEmpty());
        assertEquals("before", text(setup.storage(), setup.location()));
    }
}
