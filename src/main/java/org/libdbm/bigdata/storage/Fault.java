package org.libdbm.bigdata.storage;

import org.libdbm.bigdata.core.ErrorDetails;

import java.util.Optional;

/**
 * Decides whether an operation of a {@link MemoryStorage} fails, for tests of what callers do with storage failures.
 */
@FunctionalInterface
public interface Fault {

    /**
     * Whether {@code operation} on {@code location} fails.
     *
     * @param operation the operation about to run
     * @param location  the location it runs on
     * @return the failure to inject, or empty to proceed normally
     */
    Optional<Injection> apply(Operation operation, Location location);

    /**
     * The operation a fault is asked about.
     */
    enum Operation {
        /**
         * {@link Storage#open}.
         */
        OPEN,
        /**
         * {@link Input#read}, and each chunk of {@link Input#stream}.
         */
        READ,
        /**
         * {@link Storage#create}.
         */
        CREATE,
        /**
         * {@link Output#write}.
         */
        WRITE,
        /**
         * {@link Output#commit}.
         */
        COMMIT,
        /**
         * {@link Storage#publish}.
         */
        PUBLISH,
        /**
         * {@link Storage#list}.
         */
        LIST,
        /**
         * {@link Storage#stat}.
         */
        STAT,
        /**
         * {@link Storage#delete}.
         */
        DELETE
    }

    /**
     * An injected failure.
     *
     * @param error   the failure to return
     * @param applied true when the operation takes effect before the failure is returned (a lost response); false
     *                when it does not
     */
    record Injection(ErrorDetails error, boolean applied) {
    }
}
