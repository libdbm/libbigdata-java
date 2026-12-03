package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.core.BoolColumn;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.FloatColumn;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.StringColumn;
import com.libdbm.bigdata.core.Table;

import java.util.ArrayList;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.ok;

/**
 * Deterministic tables for the tests over more than a million rows, from a xorshift32 sequence.
 */
final class Synth {

    /**
     * The distinct {@code category} values of {@link #table}.
     */
    static final int CATEGORIES = 12;

    private Synth() {
    }

    /**
     * A fact table: {@code id} (unique), {@code key} (in [0, 1000)), {@code amount},
     * {@code score} (about a tenth NULL), {@code category} (12 distinct) and {@code flag}.
     *
     * @param rows the rows
     * @return the table, named fact
     */
    static Table table(final int rows) {
        final var random = new Sequence(42);
        final var id = new ArrayList<Long>(rows);
        final var key = new ArrayList<Long>(rows);
        final var amount = new ArrayList<Double>(rows);
        final var score = new ArrayList<Double>(rows);
        final var category = new ArrayList<String>(rows);
        final var flag = new ArrayList<Boolean>(rows);
        for (var i = 0; i < rows; i++) {
            id.add((long) i);
            key.add(random.next() % 1000);
            amount.add(random.unit() * 1000.0);
            score.add(random.next() % 10 == 0 ? null : random.unit() * 100.0);
            category.add("cat_" + random.next() % CATEGORIES);
            flag.add((random.next() & 1) == 1);
        }
        final var schema = new Schema(List.of(Field.of("id", DataType.INT64, false), Field.of("key", DataType.INT64,
                false), Field.of("amount", DataType.FLOAT64, false), Field.of("score", DataType.FLOAT64),
                Field.of("category", DataType.STRING, false), Field.of("flag", DataType.BOOLEAN, false)));
        return ok(Table.of("fact", List.of(ok(IntegerColumn.of("id", DataType.INT64, id, false)),
                ok(IntegerColumn.of("key", DataType.INT64, key, false)),
                ok(FloatColumn.of("amount", DataType.FLOAT64, amount, false)),
                ok(FloatColumn.of("score", DataType.FLOAT64, score, true)), ok(StringColumn.of("category", category,
                        false)),
                ok(BoolColumn.of("flag", flag, false))), schema));
    }

    /**
     * A dimension table: {@code key} from 0 and its {@code label}.
     *
     * @param rows the rows
     * @return the table, named dim
     */
    static Table dimension(final int rows) {
        final var key = new ArrayList<Long>(rows);
        final var label = new ArrayList<String>(rows);
        for (var i = 0; i < rows; i++) {
            key.add((long) i);
            label.add("label_" + i);
        }
        return ok(Table.of("dim", List.of(ok(IntegerColumn.of("key", DataType.INT64, key, false)),
                ok(StringColumn.of("label", label, false))),
                new Schema(List.of(Field.of("key", DataType.INT64,
                        false), Field.of("label", DataType.STRING, false)))));
    }

    /**
     * A small reproducible xorshift32 sequence.
     */
    private static final class Sequence {

        private long state;

        Sequence(final long seed) {
            state = seed == 0 ? 0x9e3779b9L : seed & 0xffffffffL;
        }

        long next() {
            var x = state;
            x ^= x << 13 & 0xffffffffL;
            x ^= x >> 17;
            x ^= x << 5 & 0xffffffffL;
            state = x & 0xffffffffL;
            return state;
        }

        /**
         * A double in [0, 1).
         */
        double unit() {
            return next() / 4294967296.0;
        }
    }
}
