package com.libdbm.bigdata.format.iceberg;

import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

/**
 * A child process for the cross-process commit test, as format.delta's {@code Appender}: appends one row of
 * {@code id} {@code args[1]} to the Iceberg table at {@code args[0]} through the default writer (the file lock
 * backend on local storage), exiting with 0 when it committed and 1, after logging the failure, when it did not.
 */
public final class Appender {

    private static final Logger LOGGER = LoggerFactory.getLogger(Appender.class);

    private Appender() {
    }

    /**
     * Appends the row.
     *
     * @param args the table's path and the id to append
     */
    static void main(final String[] args) {
        // Built here rather than by the test helpers, so the child needs no test framework on its class path.
        final var table = Table.rows("t", List.of(Map.<String, Object>of("id", Long.parseLong(args[1]))),
                new Schema(List.of(Field.of("id", DataType.INT64, false)))).value();
        final var outcome = new IcebergWriter(IcebergOptions.defaults()).write(new LocalStorage(),
                Location.file(args[0]), table);
        if (outcome instanceof Err<Long, ErrorDetails>(var error)) {
            LOGGER.error("Append of {} to {} failed: {}", args[1], args[0], error);
            System.exit(1);
        }
        System.exit(0);
    }
}
