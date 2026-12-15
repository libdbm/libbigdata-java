package com.libdbm.bigdata.sql;

import com.libdbm.bigdata.storage.TransactionLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.locks.LockSupport;

/**
 * Renews a transaction's lease on a schedule, a third of the lease apart, from {@link #start} until closed.
 */
final class Lease implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(Lease.class);

    private final TransactionLog log;
    private final String id;
    private Thread renewer;

    /**
     * The lease of transaction {@code id} in {@code log}, not yet renewed.
     */
    Lease(final TransactionLog log, final String id) {
        this.log = log;
        this.id = id;
    }

    /**
     * Starts the renewals.
     */
    void start() {
        final var every = log.lease().dividedBy(3);
        renewer = Thread.ofVirtual().name("transaction-lease").start(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                LockSupport.parkNanos(every.toNanos());
                if (Thread.currentThread().isInterrupted()) {
                    return;
                }
                try {
                    final var renewed = log.renew(id);
                    if (!renewed.ok()) {
                        LOGGER.warn("Transaction {} could not renew its lease: {}", id, renewed.error().message());
                    }
                } catch (final RuntimeException error) {
                    LOGGER.warn("Transaction {} could not renew its lease", id, error);
                }
            }
        });
    }

    @Override
    public void close() {
        if (renewer != null) {
            renewer.interrupt();
        }
    }
}
