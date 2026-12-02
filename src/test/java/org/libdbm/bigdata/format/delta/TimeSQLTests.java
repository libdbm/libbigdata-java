package org.libdbm.bigdata.format.delta;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.libdbm.bigdata.core.DataType;
import org.libdbm.bigdata.core.Field;
import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.core.Table;
import org.libdbm.bigdata.format.parquet.ParquetOptions;
import org.libdbm.bigdata.format.parquet.ParquetWriter;
import org.libdbm.bigdata.scan.Context;
import org.libdbm.bigdata.scan.Formats;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.sql.EngineOptions;
import org.libdbm.bigdata.sql.SQLEngine;

import java.nio.file.Path;
import java.time.Duration;
import java.util.*;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.libdbm.bigdata.format.delta.DeleteTests.where;
import static org.libdbm.bigdata.format.delta.FixtureTests.LOCAL;
import static org.libdbm.bigdata.format.delta.FixtureTests.location;
import static org.libdbm.bigdata.format.delta.ReaderTests.row;
import static org.libdbm.bigdata.format.delta.ReaderTests.table;
import static org.libdbm.bigdata.sql.Results.ok;

/**
 * {@code TIME} columns through SQL and the registry's mutations: SQL and mutations keep each stored form. The row
 * DELETE is a {@link DeleteTests#where} over each row.
 */
@Timeout(60)
class TimeSQLTests {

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

    @ParameterizedTest
    @EnumSource(TimeForm.class)
    void testSQLAndMutationsKeepTheForm(final TimeForm form) {
        final var path = directory.resolve("t");
        final var values = Arrays.asList(hm(9, 15, 0, 0), null, hm(23, 59, 59, 999_999), hm(0, 0, 0, 0));
        ok(new DeltaWriter(DeltaOptions.builder().time(form).build()).write(LOCAL, location(path),
                times(values, 0)));
        try (var engine = ok(SQLEngine.open(EngineOptions.builder().readOnly(false).external(true).build()))) {
            final var kept = ok(engine.execute("SELECT id FROM '" + path + "' WHERE t > '10:00' ORDER BY id"));
            assertEquals(List.of(2L), kept.rows().stream().map(row -> row.get("id")).toList());
            ok(engine.execute("UPDATE '" + path + "' SET t = TIME '11:00' WHERE t = TIME '09:15'"));
            final var mutations = ok(Formats.installed().mutations(LOCAL, location(path), Context.empty()));
            final var deleted = ok(mutations.delete(where(row -> row.get("t") instanceof Duration time
                    && time.compareTo(hm(20, 0, 0, 0)) > 0), null));
            assertEquals(OptionalLong.of(2), deleted);
            final var source = directory.resolve("source.parquet");
            ok(new ParquetWriter(ParquetOptions.defaults()).write(LOCAL, location(source),
                    times(List.of(hm(1, 2, 0, 0), hm(3, 4, 0, 0)), 3)));
            ok(engine.execute("MERGE INTO '" + path + "' d USING '" + source + "' s ON d.id = s.id "
                    + "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"));
        }
        final var log = ok(new DeltaLog(LOCAL, location(path)).snapshot(null, null));
        final var stored = form == TimeForm.MICROS ? "\"type\":\"long\"" : "\"type\":\"string\"";
        assertTrue(log.metadata().schema().contains("\"name\":\"t\"," + stored));
        final var table = ok(new DeltaReader(DeltaOptions.defaults()).read(LOCAL, location(path),
                ScanOptions.defaults()));
        assertEquals(DataType.TIME, table.schema().field("t").orElseThrow().type());
        final var rows = new ArrayList<>(table.rows());
        rows.sort(Comparator.comparing(row -> (Long) row.get("id")));
        assertEquals(Arrays.asList(hm(11, 0, 0, 0), null, hm(1, 2, 0, 0), hm(3, 4, 0, 0)),
                rows.stream().map(row -> row.get("t")).toList());
    }
}
