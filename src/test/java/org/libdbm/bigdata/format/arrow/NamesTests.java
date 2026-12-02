package org.libdbm.bigdata.format.arrow;

import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.Field;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.storage.LocalStorage;
import org.libdbm.bigdata.storage.Location;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * An Arrow schema that repeats a top-level name reads it renamed as DuckDB renames it, compared ignoring case
 * ({@code Schema.deduplicate}), in the file and the stream format. {@code duplicate_names.arrow} and {@code .arrows}
 * are pyarrow 24's: {@code a} (int64), {@code a} (string), {@code a_1} (int32) and {@code A} (double), two rows.
 */
class NamesTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final ArrowReader READER = new ArrowReader(ArrowOptions.defaults());

    private static final List<String> NAMES = List.of("a", "a_1", "a_1_1", "A_2");

    private static Location fixture(final String name) throws URISyntaxException {
        return Location.file(Path.of(Objects.requireNonNull(NamesTests.class.getResource(name)).toURI()).toString());
    }

    @Test
    void testAnArrowFileOrStreamWithARepeatedNameReadsRenamed() throws URISyntaxException {
        for (final var name : List.of("duplicate_names.arrow", "duplicate_names.arrows")) {
            final var location = fixture(name);
            assertEquals(NAMES, ok(READER.schema(LOCAL, location, ScanOptions.defaults())).fields().stream()
                    .map(Field::name).toList(), name);
            final var table = ok(READER.read(LOCAL, location, ScanOptions.defaults()));
            assertEquals(NAMES, table.schema().names(), name);
            assertEquals(List.of("x", "y"), table.column("a_1").value().orElseThrow().values(), name);
            assertEquals(List.of(3L, 4L), table.column("a_1_1").value().orElseThrow().values(), name);
            final var batched = new ArrayList<Object>();
            try (var batches = READER.batches(LOCAL, location, 1, ScanOptions.defaults())) {
                batches.forEach(batch -> batched.addAll(ok(batch).column("A_2").value().orElseThrow().values()));
            }
            assertEquals(List.of(3.5, 4.5), batched, name);
            final var projected = ok(READER.read(LOCAL, location, ScanOptions.builder()
                    .projection(List.of("a_1_1")).build()));
            assertEquals(List.of("a_1_1"), projected.schema().names(), name);
        }
    }
}
