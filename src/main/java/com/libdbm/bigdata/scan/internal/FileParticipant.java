package com.libdbm.bigdata.scan.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Prepared;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Commits;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A plain file a transaction wrote, as a participant: its {@code prepared} write in {@code storage}, which
 * {@code COPY ... TO} staged. Its commit, abort and {@link #committed} are the write's own.
 *
 * @param storage  where the file is
 * @param prepared the staged write
 */
public record FileParticipant(Storage storage, Prepared prepared) implements Participant {

    /**
     * A participant of {@code prepared}.
     *
     * @param storage  where the file is
     * @param prepared the staged write
     */
    public FileParticipant {
        Objects.requireNonNull(storage, "storage");
        Objects.requireNonNull(prepared, "prepared");
    }

    @Override
    public String key() {
        return prepared.location().toString();
    }

    /**
     * Votes yes while the staged object is there; MISSING when it is gone.
     */
    @Override
    public Result<Void, ErrorDetails> prepare() {
        return storage.stat(prepared.staged()).then(found -> found.isPresent() ? Result.ok(null) : Result.fail(
                Kind.MISSING, "The file a transaction staged for " + prepared.location() + " is gone: " + prepared
                        .staged()));
    }

    @Override
    public Result<Void, ErrorDetails> commit() {
        return prepared.commit();
    }

    @Override
    public Result<Void, ErrorDetails> abort() {
        return prepared.abort();
    }

    @Override
    public Result<Boolean, ErrorDetails> committed() {
        return prepared.committed();
    }

    @Override
    public Result<Void, ErrorDetails> release() {
        return Commits.Holding.released(prepared);
    }

    /**
     * A file's commit replaces it, so no version of it is ever taken.
     */
    @Override
    public Result<Void, ErrorDetails> rebase() {
        return Result.ok(null);
    }

    @Override
    public Map<String, Object> record() {
        final var record = new LinkedHashMap<String, Object>();
        record.put("key", key());
        record.put("kind", "file");
        record.put("token", prepared.token());
        return record;
    }
}
