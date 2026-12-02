package com.libdbm.bigdata.dataframe.internal;

import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.sql.EngineOptions;

import java.util.Objects;

/**
 * The caller's resource policy for one DataFrame execution. {@code bytes} bounds every materialization, the result and
 * an intermediate held whole; {@code rows} bounds the result only, since a later limit may trim an intermediate's rows.
 * {@code options} reaches the blocking operators.
 *
 * @param rows    the result's row cap, or null for none
 * @param bytes   the byte cap on the result and on every intermediate, or null for none
 * @param options the settings of the operators
 */
public record Context(Long rows, Long bytes, EngineOptions options) {

    /**
     * Checks the options.
     *
     * @param rows    the row cap, or null
     * @param bytes   the byte cap, or null
     * @param options the settings
     */
    public Context {
        Objects.requireNonNull(options, "options");
    }

    /**
     * The options with {@link EngineOptions#maxMaterializedBytes} set to the byte cap on an intermediate held whole (a
     * sample's input): the tighter of {@code bytes} and the options' own cap, and the library default when neither is
     * set. The intermediate is not bounded by {@code rows}. Every other setting is copied
     * ({@link EngineOptions#toBuilder}), so it reaches the plan; the caller's options are left as they are.
     *
     * @return the options to plan with
     */
    public EngineOptions capped() {
        final var cap = Limits.tighter(bytes, options.maxMaterializedBytes());
        return options.toBuilder().maxMaterializedBytes(cap == null ? Limits.BYTES : cap).build();
    }
}
