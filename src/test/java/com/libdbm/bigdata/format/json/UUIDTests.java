package com.libdbm.bigdata.format.json;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.ListColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.scan.ScanOptions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A UUID column in JSON: written as its canonical text, and read back as STRING, since JSON reads infer their
 * schema.
 */
class UUIDTests {

    @Test
    void testAUUIDColumnIsItsTextAndReadsBackAsText() {
        final var uuid = UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7");
        final var table = ok(Table.of("t", List.of(ok(ListColumn.of("u", DataType.UUID, new ArrayList<Object>(
                Arrays.asList(uuid, null)), true))), new Schema(List.of(Field.of("u", DataType.UUID)))));
        final var text = ok(new JSONWriter(JSONOptions.defaults()).text(table));
        assertEquals("[{\"u\":\"" + uuid + "\"},{\"u\":null}]", text);
        final var read = ok(new JSONReader(JSONOptions.defaults()).read(text, ScanOptions.defaults()));
        assertEquals(DataType.STRING, read.schema().fields().getFirst().type());
        assertEquals(Arrays.asList(uuid.toString(), null), read.column(0).values());
    }
}
