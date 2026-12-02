package com.libdbm.bigdata.storage.s3;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * The keys an S3 request is signed with. They are explicit; nothing reads them from the
 * environment, a profile file or instance metadata. {@link #toString} names the access key alone, never the secret or
 * the session token. Fixed credentials are their own {@link Supplier}, so {@link S3Options#credentials} takes them
 * or a supplier of keys that rotate.
 *
 * @param access  the access key id
 * @param secret  the secret access key
 * @param session the session token of temporary credentials, or null
 */
public record Credentials(String access, String secret, String session) implements Supplier<Credentials> {

    /**
     * Throws {@link NullPointerException} for a null access key or secret.
     *
     * @param access  the access key id
     * @param secret  the secret access key
     * @param session the session token of temporary credentials, or null
     */
    public Credentials {
        Objects.requireNonNull(access, "access");
        Objects.requireNonNull(secret, "secret");
    }

    /**
     * Long-term credentials, with no session token.
     *
     * @param access the access key id
     * @param secret the secret access key
     */
    public Credentials(final String access, final String secret) {
        this(access, secret, null);
    }

    /**
     * These credentials, as fixed credentials supply them.
     *
     * @return this
     */
    @Override
    public Credentials get() {
        return this;
    }

    /**
     * The credentials as text, safe to log.
     *
     * @return {@code Credentials(<access>)}: never the secret or the session token
     */
    @Override
    public String toString() {
        return "Credentials(" + access + ")";
    }
}
