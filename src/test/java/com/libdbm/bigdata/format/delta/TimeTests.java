package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.internal.Times;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link Times}, against the reference output: each form both ways, the edge times, each value that is not a
 * time of day, the schema marker, an existing column's form, and a {@code TIME} onto an unmarked column.
 */
class TimeTests {

    private static final Map<String, Object> MARKER = Map.of(Times.KEY, "time");

    private static Duration micros(final long count) {
        return Duration.ofNanos(count * 1_000);
    }

    private static Table table(final String name, final DataType type, final Map<String, Object> metadata,
            final Object... values) {
        final var field = Field.of(name, type).withMetadata(metadata);
        return ok(Table.of("x", List.of(ok(Columns.values(name, type, Arrays.asList(values)))),
                new Schema(List.of(field))));
    }

    private static Table times() {
        return table("t", DataType.TIME, Map.of("comment", "c"), Duration.ofSeconds(1), null);
    }

    @Test
    void testEachValueIsDecoded() {
        final var expected = new LinkedHashMap<Object, Long>();
        expected.put(0L, 0L);
        expected.put(86_399_999_999L, 86_399_999_999L);
        expected.put("00:00:00.000000", 0L);
        expected.put("23:59:59.999999", 86_399_999_999L);
        expected.put("1:02", 3_720_000_000L);
        expected.put(" 01:02:03 ", 3_723_000_000L);
        expected.put("01:02:03.5", 3_723_500_000L);
        expected.forEach((raw, want) -> assertEquals(micros(want), ok(Malformed.capture(() -> Times.value(raw))),
                () -> String.valueOf(raw)));
        assertNull(ok(Malformed.capture(() -> Times.value(null))));
    }

    @Test
    void testAValueThatIsNotATimeOfDayIsCorrupt() {
        for (final var raw : List.of(86_400_000_000L, -1L, "24:00:00", "01:02:03.1234567", "12:60:00", "noon", 1.5,
                true)) {
            failsWith(Malformed.capture(() -> Times.value(raw)), Kind.CORRUPT,
                    "Delta TIME column holds " + raw + ", which is not a time of day");
        }
    }

    @Test
    void testEachFormIsEncoded() {
        final var hour = Duration.ofHours(1).plus(micros(5));
        assertEquals(0L, Times.encode(Duration.ZERO, TimeForm.MICROS));
        assertEquals("00:00:00.000000", Times.encode(Duration.ZERO, TimeForm.TEXT));
        assertEquals(86_399_999_999L, Times.encode(micros(86_399_999_999L), TimeForm.MICROS));
        assertEquals("23:59:59.999999", Times.encode(micros(86_399_999_999L), TimeForm.TEXT));
        assertEquals(3_600_000_005L, Times.encode(hour, TimeForm.MICROS));
        assertEquals("01:00:00.000005", Times.encode(hour, TimeForm.TEXT));
        assertNull(Times.encode(null, TimeForm.TEXT));
        assertEquals("x", Times.encode("x", TimeForm.MICROS));
        for (final var form : TimeForm.values()) {
            assertEquals(hour, Times.value(Times.encode(hour, form)));
        }
    }

    @Test
    void testTheMarkerAndTheForm() {
        final var text = Field.of("t", DataType.STRING).withMetadata(MARKER);
        final var count = Field.of("t", DataType.INT64).withMetadata(MARKER);
        final var plain = Field.of("t", DataType.INT64);
        assertTrue(Times.stored(text));
        assertFalse(Times.stored(plain));
        assertEquals(Optional.of(TimeForm.TEXT), Times.formOf(text));
        assertEquals(Optional.of(TimeForm.MICROS), Times.formOf(count));
        assertEquals(Optional.empty(), Times.formOf(plain));
        final var physical = new Schema(List.of(plain, Field.of("u", DataType.STRING).withMetadata(MARKER)));
        final var logical = Times.logical(physical);
        assertEquals(DataType.INT64, logical.fields().getFirst().type());
        assertEquals(DataType.TIME, logical.get(1).type());
        assertEquals(MARKER, logical.get(1).metadata());
        final var none = new Schema(List.of(plain));
        assertSame(none, Times.logical(none));
    }

    @Test
    void testANewColumnTakesTheForm() {
        final var text = ok(Malformed.capture(() -> Times.store(times(), null, TimeForm.TEXT)));
        final var field = text.schema().fields().getFirst();
        assertEquals(DataType.STRING, field.type());
        assertEquals(Map.of("comment", "c", Times.KEY, "time"), field.metadata());
        assertEquals(Arrays.asList("00:00:01.000000", null), text.column(0).values());
        final var count = ok(Malformed.capture(() -> Times.store(times(), new Schema(List.of(Field.of("other",
                DataType.INT64))), TimeForm.MICROS)));
        assertEquals(DataType.INT64, count.schema().fields().getFirst().type());
        assertEquals(Arrays.asList(1_000_000L, null), count.column(0).values());
    }

    @Test
    void testAnExistingColumnKeepsItsRecordedForm() {
        final var stored = ok(Malformed.capture(() -> Times.store(times(), null, TimeForm.TEXT)));
        final var again = ok(Malformed.capture(() -> Times.store(times(), stored.schema(), TimeForm.MICROS)));
        assertEquals(DataType.STRING, again.schema().fields().getFirst().type());
        assertEquals(Arrays.asList("00:00:01.000000", null), again.column(0).values());
    }

    @Test
    void testATimeOntoAnUnmarkedColumnIsASchemaError() {
        final var existing = new Schema(List.of(Field.of("t", DataType.INT64)));
        failsWith(Malformed.capture(() -> Times.store(times(), existing, TimeForm.MICROS)), Kind.SCHEMA,
                "Column t is TIME, but the table stores it as int64 without \"extended.type\": \"time\"");
    }

    @Test
    void testATableWithoutTimeIsUnchanged() {
        final var plain = table("n", DataType.INT64, Map.of(), 1L);
        assertSame(plain, Times.store(plain, null, TimeForm.TEXT));
        assertSame(plain, Times.decode(plain, new Schema(List.of(Field.of("n", DataType.INT64)))));
    }

    @Test
    void testEachFormDecodesBack() {
        for (final var form : TimeForm.values()) {
            final var stored = ok(Malformed.capture(() -> Times.store(times(), null, form)));
            final var back = ok(Malformed.capture(() -> Times.decode(stored, stored.schema())));
            assertEquals(DataType.TIME, back.schema().fields().getFirst().type());
            assertEquals(Arrays.asList(Duration.ofSeconds(1), null), back.column(0).values());
            // An already decoded column is left as it is.
            assertSame(back.column(0), Times.decode(back, stored.schema()).column(0));
        }
    }

    @Test
    void testAStoredValueThatDoesNotDecodeIsCorrupt() {
        final var stored = table("t", DataType.STRING, MARKER, "01:00:00", "25:00:00");
        failsWith(Malformed.capture(() -> Times.decode(stored, stored.schema())), Kind.CORRUPT,
                "Delta TIME column holds 25:00:00, which is not a time of day");
        final var count = table("t", DataType.INT64, MARKER, -5L);
        failsWith(Malformed.capture(() -> Times.decode(count, count.schema())), Kind.CORRUPT,
                "Delta TIME column holds -5, which is not a time of day");
    }
}
