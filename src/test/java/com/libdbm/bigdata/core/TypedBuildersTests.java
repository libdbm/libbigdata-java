package com.libdbm.bigdata.core;

import com.libdbm.bigdata.core.internal.Columns;
import com.libdbm.bigdata.dataframe.DataFrame;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.csv.CSVReader;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.sql.Results;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that the column builders and readers give typed columns, and keep boxed what no typed column holds.
 */
class TypedBuildersTests {

    private static final Instant DAY = LocalDate.of(2024, 3, 1).atStartOfDay(ZoneOffset.UTC).toInstant();
    @TempDir
    Path directory;

    /**
     * A decimal past 18 digits stays boxed, through both {@link Columns#values} and {@link Column#of}.
     */
    @Test
    void testADecimalPast18DigitsStaysBoxed() {
        final var values = Arrays.<Object>asList(new BigInteger("1" + "0".repeat(20)), null);
        assertInstanceOf(ListColumn.class, Columns.values("c", DataType.DECIMAL, values).value());
        final var field = Field.of("c", DataType.DECIMAL).withDecimal(30, null);
        assertInstanceOf(ListColumn.class, Column.of(field, List.of(BigInteger.ONE)).value());
    }

    /**
     * CSV reads text, booleans, dates, timestamps and decimals typed.
     */
    @Test
    void testCSVReadsTextBooleansDatesTimestampsAndDecimalsTyped() {
        final var schema = new Schema(List.of(Field.of("s", DataType.STRING), Field.of("b", DataType.BOOLEAN),
                Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP), Field.decimal("m", 9, 2)));
        final var table = Results.ok(new CSVReader(CSVOptions.builder().schema(schema).build()).read(
                "s,b,d,ts,m\n"
                        + "k7,true,2024-03-01,2024-03-01 10:00:00,1.25\n"
                        + ",false,,2024-03-02 11:30:00,-3.50\n"
                        + "é,,2024-03-03,,7.00\n",
                ScanOptions.defaults()));
        assertInstanceOf(StringColumn.class, table.column("s").value().orElseThrow());
        assertInstanceOf(BoolColumn.class, table.column("b").value().orElseThrow());
        assertInstanceOf(PrimitiveColumn.class, table.column("d").value().orElseThrow());
        assertInstanceOf(PrimitiveColumn.class, table.column("ts").value().orElseThrow());
        assertInstanceOf(PrimitiveColumn.class, table.column("m").value().orElseThrow());
        assertEquals(Arrays.asList("k7", null, "é"), table.column("s").value().orElseThrow().values());
        assertEquals(Arrays.asList(true, false, null), table.column("b").value().orElseThrow().values());
        assertEquals(Arrays.asList(DAY, null, DAY.plus(Duration.ofDays(2))),
                table.column("d").value().orElseThrow().values());
    }

    /**
     * Arrow reads dates, timestamps and small decimals typed.
     */
    @Test
    void testArrowReadsDatesTimestampsAndSmallDecimalsTyped() {
        final var first = new HashMap<String, Object>();
        first.put("d", DAY);
        first.put("ts", DAY.plus(Duration.ofMinutes(5)));
        first.put("m", BigInteger.valueOf(125));
        final var second = new HashMap<String, Object>();
        second.put("d", null);
        second.put("ts", null);
        second.put("m", null);
        final var source = Results.ok(Table.rows("t", List.<Map<String, Object>>of(first, second),
                new Schema(List.of(Field.of("d", DataType.DATE), Field.of("ts", DataType.TIMESTAMP),
                        Field.decimal("m", 9, 2)))));
        final var at = Location.file(directory.resolve("t.arrow").toString());
        Results.ok(DataFrame.of(source).write(at, ArrowOptions.defaults()));
        final var read = Results.ok(Results.ok(DataFrame.read(at, ArrowOptions.defaults())).execute());
        for (final var name : List.of("d", "ts", "m")) {
            assertInstanceOf(PrimitiveColumn.class, read.column(name).value().orElseThrow(), name);
            assertEquals(source.column(name).value().orElseThrow().values(),
                    read.column(name).value().orElseThrow().values(), name);
        }
    }

    /**
     * An Arrow decimal whose 16 bytes hold more than 18 digits (here its high half set) stays boxed, with the value
     * its bytes give.
     */
    @Test
    void testAnArrowDecimalPast18DigitsStaysBoxed() throws IOException {
        final var field = Field.decimal("m", 9, 2);
        final var column = Results.ok(Column.of(field, List.of(BigInteger.valueOf(125))));
        final var source = Results.ok(Table.of("t", List.of(column), new Schema(List.of(field))));
        final var path = directory.resolve("t.arrow");
        final var at = Location.file(path.toString());
        Results.ok(DataFrame.of(source).write(at, ArrowOptions.defaults()));
        final var bytes = Files.readAllBytes(path);
        final var value = new byte[16];
        value[0] = 125;
        var found = -1;
        for (var i = 0; i + 16 <= bytes.length && found < 0; i++) {
            if (Arrays.equals(bytes, i, i + 16, value, 0, 16)) {
                found = i;
            }
        }
        assertTrue(found >= 0);
        bytes[found + 8] = 1;
        Files.write(path, bytes);
        final var read = Results.ok(Results.ok(DataFrame.read(at, ArrowOptions.defaults())).execute());
        final var back = read.column("m").value().orElseThrow();
        assertInstanceOf(ListColumn.class, back);
        assertEquals(List.of(BigInteger.ONE.shiftLeft(64).add(BigInteger.valueOf(125))), back.values());
    }
}
