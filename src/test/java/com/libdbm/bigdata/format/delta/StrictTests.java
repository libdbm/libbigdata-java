package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.core.internal.Partitions;
import com.libdbm.bigdata.format.delta.DeltaLog.Add;
import com.libdbm.bigdata.format.delta.DeltaLog.Remove;
import com.libdbm.bigdata.format.delta.internal.Actions;
import com.libdbm.bigdata.format.delta.internal.Replay;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.schema;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Delta actions and partition values are strict. An action's {@code size},
 * {@code modificationTime} and {@code deletionTimestamp} are non-negative integers; a partition integer is decimal
 * digits, a float has no surrounding whitespace, and a date is {@code yyyy-MM-dd} naming a real day. Each malformed
 * value is a CORRUPT {@link Malformed}. Hive partition inference is tested in the dataset module.
 */
@Timeout(60)
class StrictTests {

    @Nested
    class DeltaActionCounts {

        @TempDir
        Path directory;

        private static Map<String, Object> add(final Object size, final Object time) {
            final var body = new HashMap<String, Object>();
            body.put("path", "a.parquet");
            body.put("size", size);
            body.put("modificationTime", time);
            return Map.of("add", body);
        }

        @Test
        void testANonNegativeIntegerReadsWrittenEitherWay() {
            final var file = (Add) ok(Malformed.capture(() -> Actions.read(add(672L, 1700000000000.0)).orElseThrow()));
            assertEquals(List.of(672L, 1700000000000L), List.of(file.size(), file.modified()));
        }

        @Test
        void testAnythingElseIsMalformedNamingTheField() {
            final List<List<Object>> cases = List.of(List.of(1.5, 0L, "size"), List.of(-1L, 0L, "size"),
                    List.of("12", 0L, "size"), List.of(0L, Double.POSITIVE_INFINITY, "modificationTime"),
                    List.of(0L, Double.NaN, "modificationTime"));
            for (final var item : cases) {
                failsWith(Malformed.capture(() -> Actions.read(add(item.getFirst(), item.get(1))).orElseThrow()),
                        Kind.CORRUPT, "\"" + item.get(2) + "\"");
            }
            final var remove = Map.of("remove", Map.of("path", "a", "deletionTimestamp", -5L));
            failsWith(Malformed.capture(() -> (Remove) Actions.read(remove).orElseThrow()), Kind.CORRUPT,
                    "\"deletionTimestamp\"");
        }

        @Test
        void testALogWithAnInfiniteModificationTimeIsCorrupt() throws IOException {
            final var root = directory.resolve("t");
            ok(new DeltaWriter(DeltaOptions.defaults()).write(LOCAL, location(root), table(schema(Field.of("a",
                    DataType.INT64)), List.of(row("a", 1L)))));
            final var log = root.resolve("_delta_log").resolve(Replay.name(0));
            Files.writeString(log, Files.readString(log, StandardCharsets.UTF_8).replaceFirst(
                    "\"modificationTime\":\\d+", "\"modificationTime\":1e999"), StandardCharsets.UTF_8);
            failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(root), ScanOptions.defaults()),
                    Kind.CORRUPT,
                    "modificationTime");
        }
    }

    @Nested
    class PartitionValues {

        @Test
        void testAnIntegerIsDecimalDigits() {
            assertEquals(-12L, ok(Partitions.decode("-12", DataType.INT64, 0, null)));
            assertEquals(2134L, ok(Partitions.decode("02134", DataType.INT32, 0, null)));
            for (final var text : List.of("0x10", "+5", " 5", "5 ", "1e3")) {
                failsWith(Partitions.decode(text, DataType.INT64, 0, "z"), Kind.CORRUPT,
                        "Malformed partition value \"" + text + "\" for column \"z\"");
            }
            failsWith(Partitions.decode(" 1.5", DataType.FLOAT64, 0, null), Kind.CORRUPT);
            assertTrue(((Double) ok(Partitions.decode("NaN", DataType.FLOAT64, 0, null))).isNaN());
        }

        @Test
        void testADateIsYyyyMMDdNamingARealDay() {
            assertEquals(Instant.parse("2024-02-29T00:00:00Z"), ok(Partitions.decode("2024-02-29", DataType.DATE, 0,
                    null)));
            for (final var text : List.of("2024-02-30", "2023-02-29", "2024-13-01", "2024-01-02T23:00:00-05:00",
                    "2024-1-2")) {
                failsWith(Partitions.decode(text, DataType.DATE, 0, "d"), Kind.CORRUPT, text);
            }
        }
    }
}
