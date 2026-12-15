package com.libdbm.bigdata.storage;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;

import java.util.Map;

/**
 * A staged write of {@link #location}, held from a transaction's prepare to its commit or abort.
 */
public interface Prepared {

    /**
     * The location the write commits to.
     *
     * @return the target
     */
    Location location();

    /**
     * The staged object, readable until the write commits or aborts.
     *
     * @return the staged object's location
     */
    Location staged();

    /**
     * What {@link Storage#resume} takes to give this write back after a restart: a map of strings and booleans,
     * written and read as JSON.
     *
     * @return the token
     */
    Map<String, Object> token();

    /**
     * Moves the staged content to {@link #location}, whole or not at all, and deletes the staged object. Again is
     * Ok.
     *
     * @return Ok when the content is at the target, durable; an Err of kind CONFLICT for an exclusive write onto a
     * target another write took, of kind INDETERMINATE for a lost reply ({@link #committed} decides it), of kind
     * CORRUPT when the staged object no longer holds what was staged, or of kind MISSING when the write was
     * aborted
     */
    Result<Void, ErrorDetails> commit();

    /**
     * Deletes the staged object.
     *
     * @return Ok, also when it is already gone
     */
    Result<Void, ErrorDetails> abort();

    /**
     * Whether {@link #location} holds this write's content: its commit landed.
     *
     * @return true when the target's SHA-256 is the staged content's
     */
    Result<Boolean, ErrorDetails> committed();
}
