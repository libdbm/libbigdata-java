package org.libdbm.bigdata.format.delta;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.Field;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.format.delta.internal.Replay;
import org.libdbm.bigdata.scan.ScanOptions;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static org.libdbm.bigdata.format.delta.FixtureTests.location;
import static org.libdbm.bigdata.format.delta.ReaderTests.*;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * A Delta data file whose column types do not match the table's schema is CORRUPT naming the column. Iceberg's,
 * core's, CSV's, Parquet's and Arrow's checks are tested in their own packages.
 */
@Timeout(60)
class SchemaCheckTests {

    @Nested
    class ALakeDataFileThatDoesNotMatchItsSchemaIsCorrupt {

        @TempDir
        Path directory;

        @Test
        void testDelta() throws IOException {
            final var root = directory.resolve("delta");
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root), table(schema(Field.of("i",
                    DataType.INT64), Field.of("s", DataType.STRING)), List.of(row("i", 1L, "s", "x")))));
            // The log declares s a double; the file holds strings.
            final var log = root.resolve("_delta_log").resolve(Replay.name(0));
            Files.writeString(log, Files.readString(log, StandardCharsets.UTF_8).replace(
                    "{\\\"name\\\":\\\"s\\\",\\\"type\\\":\\\"string\\\"",
                    "{\\\"name\\\":\\\"s\\\",\\\"type\\\":\\\"double\\\""), StandardCharsets.UTF_8);
            failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(root), ScanOptions.defaults()),
                    Kind.CORRUPT, "Column s has type string but schema field declares");
        }
    }
}
