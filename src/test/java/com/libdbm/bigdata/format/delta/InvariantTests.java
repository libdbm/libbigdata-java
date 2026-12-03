package com.libdbm.bigdata.format.delta;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.delta.internal.Invariants;
import com.libdbm.bigdata.format.delta.internal.Schemas;
import com.libdbm.bigdata.scan.Invariant;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@link Invariants}, against the reference output: both nestings, a decoded object, several fields in order,
 * fields without one, and each malformed form.
 */
class InvariantTests {

    private static final String SHAPE = "declares delta.invariants in an unrecognized shape (expected "
            + "{\"expression\":{\"expression\":\"<sql>\"}}): ";

    private static Field field(final String name, final Object invariant) {
        return Field.of(name, DataType.INT64).withMetadata(Map.of(Invariants.KEY, invariant));
    }

    private static List<Invariant> parse(final Field... fields) {
        return ok(Malformed.capture(() -> Invariants.parse(new Schema(List.of(fields)))));
    }

    @Test
    void testBothNestings() {
        assertEquals(List.of(new Invariant("id", "id > 0")),
                parse(field("id", "{\"expression\":{\"expression\":\"id > 0\"}}")));
        assertEquals(List.of(new Invariant("id", "id > 1")), parse(field("id", "{\"expression\":\"id > 1\"}")));
        assertEquals(List.of(new Invariant("id", "id < 9")),
                parse(field("id", Map.of("expression", Map.of("expression", "id < 9")))));
    }

    @Test
    void testEachFieldInOrder() {
        assertEquals(List.of(new Invariant("b", "b > a"), new Invariant("a", "a > 0")),
                parse(field("b", "{\"expression\":{\"expression\":\"b > a\"}}"), Field.of("n", DataType.STRING),
                        field("a", "{\"expression\":\"a > 0\"}")));
        assertEquals(List.of(), parse(Field.of("n", DataType.STRING)));
    }

    @Test
    void testFromASchemaString() {
        final var text = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,"
                + "\"metadata\":{\"delta.invariants\":\"{\\\"expression\\\":{\\\"expression\\\":\\\"id > 0\\\"}}\"}}]}";
        final var schema = ok(Malformed.capture(() -> Schemas.fromJSON(text)));
        assertEquals(List.of(new Invariant("id", "id > 0")), ok(Malformed.capture(() -> Invariants.parse(schema))));
    }

    @Test
    void testInvariantsThatAreNotJSONAreCorrupt() {
        failsWith(Malformed.capture(() -> Invariants.parse(new Schema(List.of(field("id", "id > 0"))))),
                Kind.CORRUPT, "Column \"id\" declares delta.invariants that is not valid JSON: id > 0");
    }

    @Test
    void testEachUnrecognizedShapeIsCorrupt() {
        for (final var raw : List.<Object>of("{\"expression\":1}", "[1]", "{\"expression\":{\"expression\":2}}", 5L,
                "\"id > 0\"", "{}")) {
            failsWith(Malformed.capture(() -> Invariants.parse(new Schema(List.of(field("id", raw))))),
                    Kind.CORRUPT, "Column \"id\" " + SHAPE + raw);
        }
    }
}
