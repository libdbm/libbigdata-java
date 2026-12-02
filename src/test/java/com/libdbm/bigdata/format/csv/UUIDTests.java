package com.libdbm.bigdata.format.csv;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A UUID column in CSV: written as its canonical text, and read back as UUID where the caller's schema says so, from
 * text in either case; inference keeps the text as STRING.
 */
class UUIDTests {

    private static final UUID FIRST = UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7");

    private static final List<UUID> VALUES = Arrays.asList(FIRST, null,
            UUID.fromString("80000000-0000-0000-0000-000000000001"));

    private static final Schema SCHEMA = new Schema(List.of(Field.of("u", DataType.UUID)));

    @Test
    void testAUUIDColumnIsItsTextAndReadsBackUnderASchema() {
        final var table = ok(Table.of("t", List.of(ok(ListColumn.of("u", DataType.UUID, new ArrayList<Object>(VALUES),
                true))), SCHEMA));
        final var text = ok(new CSVWriter(CSVOptions.defaults()).text(table));
        assertEquals("u\n" + FIRST + "\n\n80000000-0000-0000-0000-000000000001", text);
        final var read = ok(new CSVReader(CSVOptions.builder().schema(SCHEMA).build()).read(text,
                ScanOptions.defaults()));
        assertEquals(DataType.UUID, read.schema().fields().getFirst().type());
        assertEquals(VALUES, read.column(0).values());
        assertEquals(List.of(FIRST), ok(new CSVReader(CSVOptions.builder().schema(SCHEMA).build()).read("u\n"
                + FIRST.toString().toUpperCase() + "\n", ScanOptions.defaults())).column(0).values());
        // Inferred, the text stays text.
        final var inferred = ok(new CSVReader(CSVOptions.defaults()).read(text, ScanOptions.defaults()));
        assertEquals(DataType.STRING, inferred.schema().fields().getFirst().type());
    }

    @Test
    void testTextThatIsNotAUUIDIsCorruptWhenStrict() {
        failsWith(new CSVReader(CSVOptions.builder().schema(SCHEMA).strict(true).build()).read("u\nnope\n",
                ScanOptions.defaults()), Kind.CORRUPT, "cannot parse \"nope\" as uuid");
    }
}
