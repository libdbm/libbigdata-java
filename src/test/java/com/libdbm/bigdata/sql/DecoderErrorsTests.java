package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A scan of a corrupt file names it: a reader's CORRUPT, reached through a file scan, is
 * {@code Failed to read <path>: ...}. The corrupt files are reference fixtures.
 */
class DecoderErrorsTests {

    private static final String FIXTURES = "src/test/resources/com/libdbm/bigdata/sql/corrupt/";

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
