package com.libdbm.bigdata.storage.s3;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.s3.internal.Reply;
import com.libdbm.bigdata.storage.s3.internal.Request;
import com.libdbm.bigdata.storage.s3.internal.Transport;

import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * An in-memory S3 server, path-style, enough of the API for {@link S3Storage},
 * behind the {@link Transport} boundary, with no socket. Objects with ETags, ranged (suffix ranges too, with
 * {@code Content-Range}) and conditional reads, conditional puts, paged ListObjectsV2 and multipart uploads. A
 * listing names {@code <EncodingType>url</EncodingType>} and encodes its keys, as real stores do; a fake made with
 * {@code encoded} false ignores {@code encoding-type}, as some stores do, and {@link #ignore} makes it answer
 * every GET with the whole object, as a server or proxy that ignores {@code Range} does; {@link #kms} gives every
 * object and part an ETag that is not its MD5, as SSE-KMS does. {@link #fault} can answer any request before the
 * server. A reply whose body passes the request's limit is LIMIT, as a transport ends it.
 */
final class FakeS3 implements Transport {

    private static final Pattern RANGE = Pattern.compile("bytes=(\\d+)-(\\d+)");
    private static final Pattern SUFFIX = Pattern.compile("bytes=-(\\d+)");
    private static final DateTimeFormatter HTTP = DateTimeFormatter
            .ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.ROOT).withZone(ZoneOffset.UTC);
    private final int page;
    private final boolean encoded;
    private final Map<String, Stored> objects = new HashMap<>();
    private final Map<String, TreeMap<Integer, byte[]>> uploads = new HashMap<>();
    private final List<String> log = new ArrayList<>();
    private volatile Function<Request, Result<Reply, ErrorDetails>> fault;
    private volatile boolean ignore;
    private volatile boolean kms;
    private int ids;

    /**
     * A fake returning up to 1000 keys a listing page, which encodes them.
     */
    FakeS3() {
        this(1000, true);
    }

    /**
     * A fake returning up to {@code page} keys a listing page.
     *
     * @param page    the most keys one ListObjectsV2 page returns
     * @param encoded whether a listing honours {@code encoding-type=url}
     */
    FakeS3(final int page, final boolean encoded) {
        this.page = page;
        this.encoded = encoded;
    }

    /**
     * {@code s3://bucket/<key>}.
     *
     * @param key the key
     * @return the location
     */
    static Location at(final String key) {
        return Location.parse("s3://bucket/" + key).value();
    }

    /**
     * An S3 error reply.
     *
     * @param status the status
     * @param code   the error code, also its message
     * @return the reply
     */
    static Result<Reply, ErrorDetails> error(final int status, final String code) {
        return reply(status, "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>" + code + "</Code><Message>"
                + code + "</Message></Error>");
    }

    /**
     * A reply with a text body and no headers.
     *
     * @param status the status
     * @param body   the body
     * @return the reply
     */
    static Result<Reply, ErrorDetails> reply(final int status, final String body) {
        return Result.ok(new Reply(status, Map.of(), body.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * A reply with a byte body and the given headers.
     *
     * @param status  the status
     * @param body    the body
     * @param headers name and value pairs, lower-case
     * @return the reply
     */
    static Result<Reply, ErrorDetails> reply(final int status, final byte[] body, final String... headers) {
        final var map = new LinkedHashMap<String, String>();
        for (var i = 0; i < headers.length; i += 2) {
            map.put(headers[i], headers[i + 1]);
        }
        return Result.ok(new Reply(status, map, body));
    }

    /**
     * A transport failure, as a reset connection gives.
     *
     * @return the failure
     */
    static Result<Reply, ErrorDetails> lost() {
        return Result.fail(Kind.IO, "reset");
    }

    private static String decode(final String text) {
        return URLDecoder.decode(text.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    private static Map<String, String> query(final String raw) {
        final var query = new LinkedHashMap<String, String>();
        if (raw != null && !raw.isEmpty()) {
            for (final var pair : raw.split("&")) {
                final var equals = pair.indexOf('=');
                query.put(decode(equals < 0 ? pair : pair.substring(0, equals)),
                        equals < 0 ? "" : decode(pair.substring(equals + 1)));
            }
        }
        return query;
    }

    private static String md5(final byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(bytes));
        } catch (final NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private static byte[] body(final Request request) {
        return Arrays.copyOfRange(request.body(), request.offset(), request.offset() + request.count());
    }

    /**
     * Answers requests in place of the server: an Ok reply is sent, an Err is a transport failure, and null lets the
     * server answer.
     *
     * @param value the fault, or null for none
     */
    void fault(final Function<Request, Result<Reply, ErrorDetails>> value) {
        fault = value;
    }

    /**
     * Whether a GET ignores {@code Range}, answering 200 with the whole object.
     *
     * @param value true to ignore it
     */
    void ignore(final boolean value) {
        ignore = value;
    }

    /**
     * Whether objects are encrypted as SSE-KMS (a bucket default) encrypts them: every object's and part's ETag is not
     * the MD5 of its bytes, and a {@code HEAD} names {@code x-amz-server-side-encryption: aws:kms}.
     *
     * @param value true to encrypt
     */
    void kms(final boolean value) {
        kms = value;
    }

    /**
     * A storage on this fake, signing as {@code AKID} with the secret {@code TOPSECRET}.
     *
     * @param endpoint the store's address, which only the signature and the URLs see
     * @param path     whether addressing is path-style
     * @param retries  how many times a safe request is retried
     * @return the storage
     */
    S3Storage storage(final String endpoint, final boolean path, final int retries) {
        return new S3Storage(S3Options.builder().region("us-east-1").credentials(new Credentials("AKID", "TOPSECRET"))
                .endpoint(URI.create(endpoint)).path(path).retries(retries).build(), this);
    }

    /**
     * Every request received, as {@code METHOD path?query}.
     *
     * @return a copy of the log
     */
    synchronized List<String> log() {
        return List.copyOf(log);
    }

    /**
     * The stored objects, by key.
     *
     * @return a copy
     */
    synchronized Map<String, Stored> objects() {
        return Map.copyOf(objects);
    }

    /**
     * Stores {@code bytes} at {@code key}, with an MD5 ETag, as a put does.
     *
     * @param key   the key
     * @param bytes the content
     */
    synchronized void put(final String key, final byte[] bytes) {
        store(key, bytes.clone(), null);
    }

    /**
     * Stores an object as it is.
     *
     * @param key    the key
     * @param stored the object
     */
    synchronized void put(final String key, final Stored stored) {
        objects.put(key, stored);
    }

    /**
     * Uploads still open.
     *
     * @return how many multipart uploads have started and neither completed nor aborted
     */
    synchronized int open() {
        return uploads.size();
    }

    /**
     * An object's content as text.
     *
     * @param key the key
     * @return its bytes decoded as UTF-8
     */
    synchronized String text(final String key) {
        return new String(objects.get(key).bytes(), StandardCharsets.UTF_8);
    }

    @Override
    public Result<Reply, ErrorDetails> send(final Request request, final Duration timeout) {
        final var uri = request.uri();
        synchronized (this) {
            log.add(request.method() + " " + uri.getRawPath() + (uri.getRawQuery() == null ? ""
                    : "?" + uri.getRawQuery()));
        }
        final var answer = fault;
        final var answered = answer == null ? null : answer.apply(request);
        final var sent = answered != null ? answered : serve(request);
        return sent.ok() && sent.value().body().length > request.bound(sent.value().status())
                ? Transport.over(request, sent.value().status()) : sent;
    }

    private Result<Reply, ErrorDetails> serve(final Request request) {
        final var uri = request.uri();
        final var segments = uri.getRawPath().substring(1).split("/", -1);
        final var key = String.join("/", Arrays.stream(segments).skip(1).map(FakeS3::decode).toList());
        final var query = query(uri.getRawQuery());
        synchronized (this) {
            return switch (request.method()) {
                case "GET" -> key.isEmpty() ? list(query) : get(request, key);
                case "HEAD" -> head(key);
                case "PUT" -> query.containsKey("partNumber") ? part(request, query) : put(request, key);
                case "POST" -> query.containsKey("uploads") ? start(key) : complete(key, query.get("uploadId"));
                case "DELETE" -> query.containsKey("uploadId") ? abort(query.get("uploadId")) : delete(key);
                default -> reply(405, "");
            };
        }
    }

    /**
     * The hex an ETag carries for {@code bytes}: their MD5, or under {@link #kms} the MD5 of other bytes.
     */
    private String digest(final byte[] bytes) {
        return kms ? md5(md5(bytes).getBytes(StandardCharsets.US_ASCII)) : md5(bytes);
    }

    private void store(final String key, final byte[] bytes, final String tag) {
        objects.put(key, new Stored(bytes, tag == null ? "\"" + digest(bytes) + "\"" : tag, Instant.now()));
    }

    private Result<Reply, ErrorDetails> head(final String key) {
        final var object = objects.get(key);
        if (object == null) {
            return reply(404, "");
        }
        final var length = Integer.toString(object.bytes().length);
        final var modified = HTTP.format(object.modified());
        return kms ? reply(200, new byte[0], "content-length", length, "etag", object.tag(), "last-modified", modified,
                "x-amz-server-side-encryption", "aws:kms")
                : reply(200, new byte[0], "content-length", length, "etag", object.tag(), "last-modified", modified);
    }

    private Result<Reply, ErrorDetails> get(final Request request, final String key) {
        final var object = objects.get(key);
        if (object == null) {
            return error(404, "NoSuchKey");
        }
        final var match = request.header("if-match");
        if (match != null && !match.equals(object.tag())) {
            return error(412, "PreconditionFailed");
        }
        final var header = request.header("range") == null ? "" : request.header("range");
        final var size = object.bytes().length;
        final int from;
        final int end;
        final var range = RANGE.matcher(ignore ? "" : header);
        final var suffix = SUFFIX.matcher(ignore ? "" : header);
        if (range.matches()) {
            from = Integer.parseInt(range.group(1));
            end = (int) Math.min(Long.parseLong(range.group(2)) + 1, size);
        } else if (suffix.matches()) {
            from = (int) Math.max(0, size - Long.parseLong(suffix.group(1)));
            end = size;
        } else {
            return reply(200, object.bytes(), "etag", object.tag(), "content-length",
                    Integer.toString(size));
        }
        if (from >= size) {
            return error(416, "InvalidRange");
        }
        return reply(206, Arrays.copyOfRange(object.bytes(), from, end), "etag", object.tag(), "content-range",
                "bytes " + from + "-" + (end - 1) + "/" + size);
    }

    private Result<Reply, ErrorDetails> put(final Request request, final String key) {
        if ("*".equals(request.header("if-none-match")) && objects.containsKey(key)) {
            return error(412, "PreconditionFailed");
        }
        final var source = request.header("x-amz-copy-source");
        if (source != null) {
            final var from = decode(source.substring(source.indexOf('/', 1) + 1));
            if (!objects.containsKey(from)) {
                return error(404, "NoSuchKey");
            }
            store(key, objects.get(from).bytes().clone(), null);
            return reply(200, "<CopyObjectResult><ETag>" + objects.get(key).tag() + "</ETag></CopyObjectResult>");
        }
        store(key, body(request), null);
        return reply(200, new byte[0], "etag", objects.get(key).tag());
    }

    private Result<Reply, ErrorDetails> delete(final String key) {
        objects.remove(key);
        return reply(204, "");
    }

    private String escape(final String key) {
        if (encoded) {
            return URLEncoder.encode(key, StandardCharsets.UTF_8);
        }
        return key.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }

    private Result<Reply, ErrorDetails> list(final Map<String, String> query) {
        final var prefix = query.getOrDefault("prefix", "");
        final var delimiter = query.get("delimiter");
        final var after = query.get("continuation-token");
        final var all = new TreeMap<String, Boolean>();
        for (final var key : new TreeSet<>(objects.keySet())) {
            if (!key.startsWith(prefix)) {
                continue;
            }
            final var rest = key.substring(prefix.length());
            final var slash = delimiter == null ? -1 : rest.indexOf(delimiter);
            if (slash >= 0) {
                all.put(prefix + rest.substring(0, slash + 1), true);
            } else {
                all.put(key, false);
            }
        }
        final var start = after == null ? 0 : Integer.parseInt(after);
        final var slice = all.entrySet().stream().skip(start).limit(page).toList();
        final var more = start + slice.size() < all.size();
        final var body = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
        if (encoded) {
            body.append("<EncodingType>url</EncodingType>");
        }
        body.append("<IsTruncated>").append(more).append("</IsTruncated>");
        if (more) {
            body.append("<NextContinuationToken>").append(start + slice.size()).append("</NextContinuationToken>");
        }
        for (final var entry : slice) {
            if (entry.getValue()) {
                body.append("<CommonPrefixes><Prefix>").append(escape(entry.getKey()))
                        .append("</Prefix></CommonPrefixes>");
            } else {
                final var object = objects.get(entry.getKey());
                body.append("<Contents><Key>").append(escape(entry.getKey())).append("</Key><LastModified>")
                        .append(DateTimeFormatter.ISO_INSTANT.format(object.modified()))
                        .append("</LastModified><ETag>").append(object.tag().replace("\"", "&quot;"))
                        .append("</ETag><Size>").append(object.bytes().length).append("</Size></Contents>");
            }
        }
        body.append("</ListBucketResult>");
        return reply(200, body.toString());
    }

    private Result<Reply, ErrorDetails> start(final String key) {
        final var id = "upload-" + ids++;
        uploads.put(id, new TreeMap<>());
        return reply(200, "<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult><Key>" + key
                + "</Key><UploadId>" + id + "</UploadId></InitiateMultipartUploadResult>");
    }

    private Result<Reply, ErrorDetails> part(final Request request, final Map<String, String> query) {
        final var parts = uploads.get(query.get("uploadId"));
        if (parts == null) {
            return error(404, "NoSuchUpload");
        }
        final var bytes = body(request);
        parts.put(Integer.parseInt(query.get("partNumber")), bytes);
        return reply(200, new byte[0], "etag", "\"" + digest(bytes) + "\"");
    }

    private Result<Reply, ErrorDetails> complete(final String key, final String id) {
        final var parts = uploads.remove(id);
        if (parts == null) {
            return error(404, "NoSuchUpload");
        }
        final var total = parts.values().stream().mapToInt(bytes -> bytes.length).sum();
        final var bytes = new byte[total];
        final var digests = new byte[parts.size() * 16];
        var at = 0;
        var number = 0;
        for (final var part : parts.values()) {
            System.arraycopy(part, 0, bytes, at, part.length);
            at += part.length;
            System.arraycopy(HexFormat.of().parseHex(digest(part)), 0, digests, 16 * number++, 16);
        }
        store(key, bytes, "\"" + digest(digests) + "-" + parts.size() + "\"");
        return reply(200, "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult><Key>" + key
                + "</Key></CompleteMultipartUploadResult>");
    }

    private Result<Reply, ErrorDetails> abort(final String id) {
        uploads.remove(id);
        return reply(204, "");
    }

    /**
     * A stored object.
     *
     * @param bytes    its content
     * @param tag      its ETag, quoted
     * @param modified when it was written
     */
    record Stored(byte[] bytes, String tag, Instant modified) {
    }
}
