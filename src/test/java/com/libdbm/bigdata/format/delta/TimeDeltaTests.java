package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FilterOp;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.RowFilter;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static com.libdbm.bigdata.format.delta.FixtureTests.location;
import static com.libdbm.bigdata.format.delta.ReaderTests.row;
import static com.libdbm.bigdata.format.delta.ReaderTests.table;
import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code TIME} columns through the writer and reader, in each stored form; SQL and mutations are in
 * {@link TimeSQLTests}. A filter on TIME skips no file that matches: it goes through {@link DeltaReader} with a
 * {@link RowFilter}.
 */
@Timeout(60)
class TimeDeltaTests {

    private static final List<Duration> VALUES = Arrays.asList(hm(9, 15, 0, 0), null, hm(23, 59, 59, 999_999),
            hm(0, 0, 0, 0));

    private static final Schema TIMES = new Schema(List.of(Field.of("id", DataType.INT64, false),
            Field.of("t", DataType.TIME, true)));

    @TempDir
    Path directory;

    /**
     * A time of day of {@code hours}, {@code minutes}, {@code seconds} and {@code micros}.
     */
    private static Duration hm(final int hours, final int minutes, final int seconds, final int micros) {
        return Duration.ofHours(hours).plusMinutes(minutes).plusSeconds(seconds).plusNanos(micros * 1000L);
    }

    /**
     * A table of an {@code id} from {@code from} and a {@code TIME} column {@code t}.
     */
    private static Table times(final List<Duration> values, final long from) {
        final var rows = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < values.size(); i++) {
            rows.add(row("id", from + i, "t", values.get(i)));
        }
        return table(TIMES, rows);
    }

    private static DeltaWriter writer(final TimeForm form) {
        return new DeltaWriter(DeltaOptions.builder().time(form).build());
    }

    private static String type(final TimeForm form) {
        return form == TimeForm.MICROS ? "long" : "string";
    }

    private static TimeForm other(final TimeForm form) {
        return form == TimeForm.MICROS ? TimeForm.TEXT : TimeForm.MICROS;
    }

    private Path path() {
        return directory.resolve("t");
    }

    /**
     * The {@code t} values of the table, ordered by {@code id}; {@code t} must read as {@code TIME}.
     */
    private List<Object> read(final ScanOptions scan) {
        final var table = ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()), scan));
        assertEquals(DataType.TIME, table.schema().field("t").orElseThrow().type());
        final var rows = new ArrayList<>(table.rows());
        rows.sort(Comparator.comparing(row -> (Long) row.get("id")));
        return rows.stream().map(row -> row.get("t")).toList();
    }

    private List<Object> read() {
        return read(ScanOptions.defaults());
    }

    /**
     * The {@code t} field of the table's latest schema, as the log records it.
     */
    private Map<?, ?> logged() throws IOException {
        final List<Path> commits;
        try (var files = Files.list(path().resolve("_delta_log"))) {
            commits = files.filter(file -> file.toString().endsWith(".json")).sorted().toList();
        }
        String schema = null;
        for (final var file : commits) {
            for (final var line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (ok(JSON.parse(line, true)) instanceof Map<?, ?> action
                        && action.get("metaData") instanceof Map<?, ?> metadata) {
                    schema = (String) metadata.get("schemaString");
                }
            }
        }
        final var fields = (List<?>) ((Map<?, ?>) ok(JSON.parse(schema, true))).get("fields");
        return fields.stream().map(field -> (Map<?, ?>) field).filter(field -> "t".equals(field.get("name")))
                .findFirst().orElseThrow();
    }

    @Test
    void testATIMEColumnOnAnExistingColumnWithoutTheMarkerIsASchemaError() {
        final var plain = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("t", DataType.INT64,
                true)));
        ok(writer(TimeForm.MICROS).write(LOCAL, location(path()), table(plain, List.of(row("id", 0L, "t", 1L)))));
        failsWith(writer(TimeForm.MICROS).write(LOCAL, location(path()), times(List.of(hm(1, 0, 0, 0)), 0)),
                Kind.SCHEMA, "extended.type");
    }

    @Test
    void testAStoredValueThatIsNotATimeOfDayIsCorrupt() {
        final var marked = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("t", DataType.INT64,
                true).withMetadata(Map.of("extended.type", "time"))));
        ok(writer(TimeForm.MICROS).write(LOCAL, location(path()), table(marked, List.of(row("id", 0L, "t",
                Duration.ofDays(2).toNanos() / 1000)))));
        failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()), ScanOptions.defaults()),
                Kind.CORRUPT);
    }

    @Test
    void testATableListingTheTimeTypeReaderFeatureIsUnsupported() throws IOException {
        ok(writer(TimeForm.MICROS).write(LOCAL, location(path()), times(VALUES, 0)));
        Files.writeString(path().resolve("_delta_log/" + String.format("%020d", 1) + ".json"), JSON.write(Map.of(
                "protocol", Map.of("minReaderVersion", 3, "minWriterVersion", 7, "readerFeatures",
                        List.of("timeType"), "writerFeatures", List.of("timeType"))))
                + "\n",
                StandardCharsets.UTF_8);
        failsWith(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path()), ScanOptions.defaults()),
                Kind.UNSUPPORTED, "timeType");
    }

    @Nested
    class Form {

        @ParameterizedTest
        @EnumSource(TimeForm.class)
        void testRoundTripsAndRecordsTheStoredType(final TimeForm form) throws IOException {
            ok(writer(form).write(LOCAL, location(path()), times(VALUES, 0)));
            assertEquals(VALUES, read());
            assertEquals(type(form), logged().get("type"));
            assertEquals(Map.of("extended.type", "time"), logged().get("metadata"));
            final var schema = ok(new DeltaReader(DeltaOptions.defaults()).schema(LOCAL, location(path())));
            assertEquals(DataType.TIME, schema.field("t").orElseThrow().type());
        }

        @ParameterizedTest
        @EnumSource(TimeForm.class)
        void testPartitionsByATIMEColumn(final TimeForm form) throws IOException {
            final var partitioned = new DeltaWriter(DeltaOptions.builder().time(form).partitions(List.of("t"))
                    .build());
            ok(partitioned.write(LOCAL, location(path()), times(VALUES, 0)));
            assertEquals(VALUES, read());
            final List<String> names;
            try (var entries = Files.list(path())) {
                names = entries.map(entry -> entry.getFileName().toString()).toList();
            }
            assertTrue(names.contains(form == TimeForm.MICROS ? "t=" + hm(9, 15, 0, 0).toNanos() / 1000
                    : "t=09%3A15%3A00.000000"), names.toString());
        }

        @ParameterizedTest
        @EnumSource(TimeForm.class)
        void testAnAppendKeepsTheRecordedForm(final TimeForm form) throws IOException {
            ok(writer(form).write(LOCAL, location(path()), times(VALUES, 0)));
            ok(writer(other(form)).write(LOCAL, location(path()), times(List.of(hm(12, 30, 0, 0)), 10)));
            assertEquals(type(form), logged().get("type"));
            final var expected = new ArrayList<Object>(VALUES);
            expected.add(hm(12, 30, 0, 0));
            assertEquals(expected, read());
        }

        @ParameterizedTest
        @EnumSource(TimeForm.class)
        void testAnOverwriteKeepsTheRecordedForm(final TimeForm form) throws IOException {
            ok(writer(form).write(LOCAL, location(path()), times(VALUES, 0)));
            final var overwrite = new DeltaWriter(DeltaOptions.builder().time(other(form))
                    .mode(DeltaWriteMode.OVERWRITE).build());
            ok(overwrite.write(LOCAL, location(path()), times(List.of(hm(12, 30, 0, 0)), 0)));
            assertEquals(type(form), logged().get("type"));
            assertEquals(List.of(hm(12, 30, 0, 0)), read());
        }

        @ParameterizedTest
        @EnumSource(TimeForm.class)
        void testAFilterOnTIMESkipsNoFileThatMatches(final TimeForm form) {
            ok(writer(form).write(LOCAL, location(path()), times(List.of(hm(9, 15, 0, 0)), 0)));
            ok(writer(form).write(LOCAL, location(path()), times(List.of(hm(10, 30, 0, 0)), 1)));
            // A stored TIME's statistics are in its stored form, which a filter on TIME values cannot be judged
            // against, so the file holding 10:30 is kept under each filter.
            for (final var filter : List.of(RowFilter.compare("t", FilterOp.EQ, "10:30"),
                    RowFilter.compare("t", FilterOp.EQ, "10:30:00"), RowFilter.compare("t", FilterOp.GT, "10:00"))) {
                final var kept = read(ScanOptions.builder().filter(filter).build());
                assertTrue(kept.contains(hm(10, 30, 0, 0)), filter.toString());
            }
        }
    }
}
