package com.libdbm.bigdata.storage.s3.internal;

import com.libdbm.bigdata.storage.s3.Credentials;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * Signs S3 requests with AWS Signature Version 4, in the {@code Authorization} header.
 */
public final class Signer {

    /**
     * What a request whose body is not hashed carries as its payload hash.
     */
    public static final String UNSIGNED = "UNSIGNED-PAYLOAD";

    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
            .withZone(ZoneOffset.UTC);
    private static final Pattern SPACE = Pattern.compile("\\s+");
    private static final HexFormat HEX = HexFormat.of();

    private final Credentials credentials;
    private final String region;
    private final String service;

    /**
     * A signer for the {@code s3} service.
     *
     * @param credentials the keys to sign with
     * @param region      the region to sign for
     */
    public Signer(final Credentials credentials, final String region) {
        this.credentials = credentials;
        this.region = region;
        this.service = "s3";
    }

    /**
     * The hex SHA-256 of {@code bytes} from {@code offset}.
     *
     * @param bytes  the bytes
     * @param offset where they start
     * @param count  how many there are
     * @return the lower-case hex digest
     */
    public static String hash(final byte[] bytes, final int offset, final int count) {
        final var digest = sha256();
        digest.update(bytes, offset, count);
        return HEX.formatHex(digest.digest());
    }

    private static String hex(final String text) {
        final var bytes = text.getBytes(StandardCharsets.UTF_8);
        return hash(bytes, 0, bytes.length);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (final GeneralSecurityException error) {
            throw new IllegalStateException("The JDK has no SHA-256", error);
        }
    }

    private static byte[] hmac(final byte[] key, final String text) {
        try {
            final var mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(text.getBytes(StandardCharsets.UTF_8));
        } catch (final GeneralSecurityException error) {
            throw new IllegalStateException("The JDK has no HmacSHA256", error);
        }
    }

    /**
     * The headers to send with a request: {@code headers} (which must hold {@code host}) lower-cased, their values
     * trimmed with runs of white space folded, plus {@code x-amz-date}, {@code x-amz-content-sha256},
     * {@code x-amz-security-token} for temporary credentials, and {@code authorization}. Every header returned but
     * {@code authorization} is signed.
     *
     * @param method  the HTTP method
     * @param path    the unencoded request path, encoded here as the request URL must be with {@link Escapes#path}
     * @param query   the unencoded query parameters, encoded as {@link Escapes#query}
     * @param headers the headers to sign
     * @param hash    the hex SHA-256 of the body, or {@link #UNSIGNED}
     * @param time    when the request is signed
     * @return the headers, sorted by name, then {@code authorization}
     */
    public Map<String, String> sign(final String method, final String path, final Map<String, String> query,
            final Map<String, String> headers, final String hash, final Instant time) {
        final var stamp = STAMP.format(time);
        final var day = stamp.substring(0, 8);
        final var all = new TreeMap<String, String>();
        for (final var entry : headers.entrySet()) {
            all.put(entry.getKey().toLowerCase(Locale.ROOT), SPACE.matcher(entry.getValue().trim()).replaceAll(" "));
        }
        all.put("x-amz-date", stamp);
        all.put("x-amz-content-sha256", hash);
        if (credentials.session() != null) {
            all.put("x-amz-security-token", credentials.session());
        }
        final var signed = String.join(";", all.keySet());
        final var request = new StringBuilder(256);
        request.append(method).append('\n').append(Escapes.path(path)).append('\n').append(Escapes.query(query))
                .append('\n');
        for (final var entry : all.entrySet()) {
            request.append(entry.getKey()).append(':').append(entry.getValue()).append('\n');
        }
        request.append('\n').append(signed).append('\n').append(hash);
        final var scope = day + "/" + region + "/" + service + "/aws4_request";
        final var text = "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hex(request.toString());
        var key = hmac(("AWS4" + credentials.secret()).getBytes(StandardCharsets.UTF_8), day);
        key = hmac(key, region);
        key = hmac(key, service);
        key = hmac(key, "aws4_request");
        final var signature = HEX.formatHex(hmac(key, text));
        final var out = new LinkedHashMap<String, String>(all);
        out.put("authorization", "AWS4-HMAC-SHA256 Credential=" + credentials.access() + "/" + scope
                + ", SignedHeaders=" + signed + ", Signature=" + signature);
        return out;
    }
}
