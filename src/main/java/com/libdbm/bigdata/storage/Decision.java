package com.libdbm.bigdata.storage;

/**
 * How a transaction in a {@link TransactionLog} ended, once decided.
 */
public enum Decision {
    /**
     * Every participant's commit is to be written.
     */
    COMMITTED,
    /**
     * Every participant's commit is to be discarded.
     */
    ABORTED
}
