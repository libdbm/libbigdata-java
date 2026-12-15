package com.libdbm.bigdata.storage;

/**
 * What becomes of a table a commit made outside a {@link TransactionLog} blocked: the transaction's change written
 * over that commit, or dropped.
 */
public enum Resolution {
    /**
     * The transaction's change is written over the outside commit.
     */
    COMMIT,
    /**
     * The transaction's change to the table is dropped.
     */
    ABANDON
}
