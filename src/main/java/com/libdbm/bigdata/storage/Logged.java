package com.libdbm.bigdata.storage;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * One transaction a {@link TransactionLog} holds, not yet finished.
 *
 * @param id       the transaction
 * @param intent   what the transaction said it would write, before its first prepare
 * @param prepared its prepared record, or empty before every participant voted yes
 * @param decision its decision, or empty while undecided
 * @param applied  the keys whose commits are written
 * @param blocked  the keys a commit made outside the log blocked: it took the version the transaction's prepared
 *                 commit was for, and conflicts with it
 * @param resolved how each blocked key was resolved, when it was
 * @param lease    when its lease runs out, unless renewed; empty when none is recorded
 */
public record Logged(String id, Map<String, Object> intent, Optional<Map<String, Object>> prepared,
        Optional<Decision> decision, Set<String> applied, Set<String> blocked, Map<String, Resolution> resolved,
        Optional<Instant> lease) {

    /**
     * A transaction as the log holds it, its collections copied.
     */
    public Logged {
        intent = Map.copyOf(intent);
        prepared = prepared.map(Map::copyOf);
        applied = Set.copyOf(applied);
        blocked = Set.copyOf(blocked);
        resolved = Map.copyOf(resolved);
    }
}
