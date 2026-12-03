package com.libdbm.bigdata.scan;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.RowFilter;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests the records of the mutation and invariant contracts, and that the contracts compose.
 */
class ContractsTests {

    @Test
    void testReadsCopiesItsColumns() {
        final var columns = new HashSet<>(Set.of("a"));
        final var reads = new Reads(columns, null);
        columns.add("b");
        assertEquals(Set.of("a"), reads.columns());
        assertEquals(Set.of("a"), Reads.of("a").columns());
        assertNull(Reads.of("a").filter());
    }

    @Test
    void testReadsKeepsItsFilter() {
        final var filter = RowFilter.nulls("a", true);
        assertEquals(filter, new Reads(Set.of("a"), filter).filter());
    }

    @Test
    void testRequiredFieldsRejectNull() {
        assertThrows(NullPointerException.class, () -> new Reads(null, null));
        assertThrows(NullPointerException.class, () -> new Invariant(null, "id > 0"));
        assertThrows(NullPointerException.class, () -> new Invariant("id", null));
    }

    @Test
    void testTheFunctionsAreLambdasThatReturnResults() {
        final Mutations.Where where = rows -> BoolColumn.of("w", List.of(true, false));
        final Mutations.Setter setter = rows -> Result.fail(Kind.INVALID, "no column");
        final Mutations.Pair pair = (target, source) -> Result.fail(Kind.INVALID, "no pair");
        final InvariantEvaluator evaluator = (table, predicate) -> Result.ok(predicate.length() > 0 ? 1L : 0L);
        final var matched = where.apply(null).value();
        assertEquals(List.of(true, false), List.of(matched.toBoolean(0), matched.toBoolean(1)));
        assertEquals("no column", setter.apply(null).error().message());
        assertEquals("no pair", pair.apply(null, null).error().message());
        assertEquals(1L, evaluator.violations(null, "id > 0").value());
    }
}
