package org.libdbm.bigdata.sql;

import org.junit.jupiter.api.Test;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.dataframe.DataFrame;
import org.libdbm.bigdata.storage.Location;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A scan of a corrupt file names it: a reader's CORRUPT, reached through a file scan, is
 * {@code Failed to read <path>: ...}. The corrupt files are reference fixtures.
 */
class DecoderErrorsTests {

    private static final String FIXTURES = "src/test/resources/org/libdbm/bigdata/sql/corrupt/";

    @Test
    void testAScanOfACorruptFileNamesIt() {
        for (final var name : List.of("short_column.arrow", "int_range.avro")) {
            final var path = FIXTURES + name;
            final var frame = ok(DataFrame.read(Location.file(path)));
            final var error = failsWith(frame.execute(), Kind.CORRUPT);
            assertTrue(error.message().startsWith("Failed to read " + path + ": "), error.message());
        }
    }
}
