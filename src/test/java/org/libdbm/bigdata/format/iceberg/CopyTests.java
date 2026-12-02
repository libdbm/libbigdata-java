package org.libdbm.bigdata.format.iceberg;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A copied Iceberg table is written and expired through its own files, never the original's, whose paths its metadata
 * still names: an append to a copy and its expiry, with external paths allowed or not.
 */
class CopyTests {

    private static final LocalStorage STORAGE = new LocalStorage();

    @TempDir
    Path directory;

    private static Table rows(final long id) {
        return ok(Table.rows("t", List.of(Map.of("id", id))));
    }

    /**
     * Every file under {@code root}, relative to it.
     */
    private static TreeSet<String> files(final Path root) {
        try (Stream<Path> paths = Files.walk(root)) {
            final var out = new TreeSet<String>();
            paths.filter(Files::isRegularFile).forEach(file -> out.add(root.relativize(file).toString()));
            return out;
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static List<Long> ids(final Path root) {
        return ok(new IcebergReader(IcebergOptions.defaults()).read(STORAGE, Location.file(root.toString()),
                ScanOptions.defaults())).rows().stream().map(row -> (Long) row.get("id")).sorted().toList();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAppendAndExpireACopy(final boolean external) {
        final var original = directory.resolve("a");
        final var writer = new IcebergWriter(IcebergOptions.defaults());
        for (final var id : List.of(1L, 2L, 3L)) {
            ok(writer.write(STORAGE, Location.file(original.toString()), rows(id)));
        }
        final var copy = directory.resolve("b");
        Tables.clone(original, copy);
        final var before = files(original);

        final var copied = new IcebergWriter(IcebergOptions.builder().external(external).build());
        final var at = Location.file(copy.toString());
        ok(copied.write(STORAGE, at, rows(4)));
        assertTrue(ok(copied.expire(STORAGE, at, 1, null)) > 0);

        assertEquals(before, files(original));
        assertEquals(List.of(1L, 2L, 3L), ids(original));
        assertEquals(List.of(1L, 2L, 3L, 4L), ids(copy));
    }
}
