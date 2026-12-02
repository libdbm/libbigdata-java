package org.libdbm.bigdata.format.delta;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.delta.internal.Checkpoints;
import org.libdbm.bigdata.storage.Location;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.libdbm.bigdata.format.delta.FixtureTests.*;
import static org.libdbm.bigdata.sql.Results.failsWith;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * {@code _last_checkpoint} is a hint. A part count past the
 * cap of 10,000, or below 1, is ignored before any part location is built, and the table reads from its commits.
 * A pointer that cannot be used is ignored, whatever is wrong with it.
 */
@Timeout(60)
class PointerTests {

    @TempDir
    Path directory;

    /**
     * Three one-row commits, then {@code text} as the pointer.
     */
    private void table(final String text) throws IOException {
        for (var i = 0L; i < 3; i++) {
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(directory), ok(Table.rows("t",
                    List.of(Map.of("id", i))))));
        }
        Files.writeString(directory.resolve("_delta_log").resolve(Checkpoints.POINTER), text);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, -3, 10_001, 2_000_000_000})
    void testAPointerOfPartsIsIgnored(final long parts) throws IOException {
        table("{\"version\":2,\"size\":1,\"parts\":" + parts + "}");
        assertEquals(List.of(0L, 1L, 2L), ids(read(directory, null)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "not json", "[2]", "{\"version\":-1}", "{\"version\":\"2\"}", "{\"version\":2.0}",
            "{\"version\":2}", "{\"version\":2,\"parts\":2}"})
    void testAPointerThatCannotBeUsedIsIgnored(final String text) throws IOException {
        // The last two name checkpoints that do not exist.
        table(text);
        assertEquals(List.of(0L, 1L, 2L), ids(read(directory, null)));
    }

    @Test
    void testAPointerPast1MiBIsIgnored() {
        final var storage = LogCostTests.build(12);
        LogCostTests.clean(storage, 10);
        final var pointer = Location.parse("mem://b/t/_delta_log/" + Checkpoints.POINTER).value();
        final var hidden = new LogCostTests.Unlisted(storage, ".checkpoint.parquet");
        // Under the cap, the pointer leads to the checkpoint the listing hides.
        ok(storage.delete(pointer));
        ok(storage.publish(pointer, ("{\"version\":10}" + " ".repeat((1 << 20) - 14)).getBytes(
                StandardCharsets.UTF_8)));
        assertEquals(12, ok(LogCostTests.read(hidden)).size());
        // Past it, the pointer is not read, and without the commits the checkpoint covers the log has a gap.
        ok(storage.delete(pointer));
        ok(storage.publish(pointer, ("{\"version\":10}" + " ".repeat((1 << 20) - 13)).getBytes(
                StandardCharsets.UTF_8)));
        failsWith(LogCostTests.read(hidden), Kind.CORRUPT, "version 0 is missing");
    }
}
