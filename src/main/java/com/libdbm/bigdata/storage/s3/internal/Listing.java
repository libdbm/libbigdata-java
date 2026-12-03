package com.libdbm.bigdata.storage.s3.internal;

import com.libdbm.bigdata.core.Err;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Ok;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Location;
import org.w3c.dom.Element;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * One ListObjectsV2 listing, its pages read as the stream is consumed. A truncated page with no continuation token
 * or one already given, an unreadable page or key, or a failed request ends the listing with an Err.
 */
public final class Listing implements Iterator<Result<Entry, ErrorDetails>> {

    /**
     * The most bytes a page may hold: 4 MiB, more than {@link Call#XML}, since a page of 1,000 keys of 1,024 bytes,
     * URL-encoded, can pass 3 MB.
     */
    private static final int PAGE = 4 << 20;

    private final Client client;
    private final Location prefix;
    private final boolean recursive;
    private final String start;
    private final Set<String> seen = new HashSet<>();
    private final ArrayDeque<Result<Entry, ErrorDetails>> pending = new ArrayDeque<>();
    private String token;
    private boolean done;

    private Listing(final Client client, final Location prefix, final boolean recursive) {
        this.client = client;
        this.prefix = prefix;
        this.recursive = recursive;
        this.start = prefix.path().isEmpty() ? "" : prefix.path() + "/";
    }

    /**
     * The entries under {@code prefix}.
     *
     * @param client    what sends the requests
     * @param prefix    the directory or key prefix
     * @param recursive false for the direct children and the common prefixes as directories; true for every object
     * @return the entries, lazily; a failure ends the stream with an Err
     */
    public static Stream<Result<Entry, ErrorDetails>> of(final Client client, final Location prefix,
            final boolean recursive) {
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(new Listing(client, prefix, recursive),
                Spliterator.ORDERED | Spliterator.NONNULL), false);
    }

    /**
     * A listing's time in whole seconds, as {@code stat}'s {@code Last-Modified} is: some stores list milliseconds
     * that a {@code HEAD} of the same object drops, and one object must have one time whichever call gives it.
     */
    private static Instant instant(final String text) {
        return OffsetDateTime.parse(text.trim()).toInstant().truncatedTo(ChronoUnit.SECONDS);
    }

    @Override
    public boolean hasNext() {
        while (pending.isEmpty() && !done) {
            page();
        }
        return !pending.isEmpty();
    }

    @Override
    public Result<Entry, ErrorDetails> next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        return pending.removeFirst();
    }

    /**
     * Reads the next page into {@link #pending}, or the failure that ends the listing.
     */
    private void page() {
        done = true;
        final var query = new LinkedHashMap<String, String>();
        query.put("list-type", "2");
        query.put("prefix", start);
        query.put("encoding-type", "url");
        if (!recursive) {
            query.put("delimiter", "/");
        }
        if (token != null) {
            query.put("continuation-token", token);
        }
        final var sent = client.send(Call.of("list", "GET", prefix).bucket().query(query).limit(PAGE).idempotent());
        if (!(sent instanceof Ok<Reply, ErrorDetails>(var reply))) {
            pending.add(sent.cast());
            return;
        }
        if (reply.status() != 200) {
            pending.add(Result.err(Errors.failure("list", prefix, reply.status(), reply.text())));
            return;
        }
        final var read = read(reply.text());
        if (!(read instanceof Ok<List<Entry>, ErrorDetails>(var entries))) {
            pending.add(read.cast());
            return;
        }
        for (final var entry : entries) {
            pending.add(Result.ok(entry));
        }
        done = token == null;
    }

    private Result<Entry, ErrorDetails> unreadable(final String reason) {
        return Result.fail(Kind.IO, "S3 list of " + prefix + " returned an unreadable response: " + reason);
    }

    /**
     * A page's entries, setting {@link #token} to the next page's or null at the last.
     */
    private Result<List<Entry>, ErrorDetails> read(final String body) {
        final var parsed = Errors.parse(body);
        if (!(parsed instanceof Ok<Element, ErrorDetails>(var root))) {
            return unreadable(parsed.error().message()).cast();
        }
        // Keys are decoded only when the reply says it encoded them.
        final var encoded = "url".equals(Errors.text(root, "EncodingType"));
        final var entries = new ArrayList<Entry>();
        for (final var contents : Errors.children(root, "Contents")) {
            final var child = child(Errors.text(contents, "Key"), false, encoded);
            if (child instanceof Err<Location, ErrorDetails>) {
                return child.cast();
            }
            final var location = child.value();
            if (location == null) {
                continue;
            }
            final var size = Errors.text(contents, "Size");
            final var modified = Errors.text(contents, "LastModified");
            if (size == null || modified == null) {
                return unreadable("a Contents element has no " + (size == null ? "Size" : "LastModified")).cast();
            }
            try {
                final var tag = Errors.text(contents, "ETag");
                entries.add(Entry.object(location, Long.parseLong(size.trim()), instant(modified),
                        tag == null ? "" : tag));
            } catch (final NumberFormatException | DateTimeParseException error) {
                return unreadable(error.getMessage()).cast();
            }
        }
        for (final var common : Errors.children(root, "CommonPrefixes")) {
            final var child = child(Errors.text(common, "Prefix"), true, encoded);
            if (child instanceof Err<Location, ErrorDetails>) {
                return child.cast();
            }
            if (child.value() != null) {
                entries.add(Entry.directory(child.value(), Instant.EPOCH));
            }
        }
        token = null;
        if ("true".equals(Errors.text(root, "IsTruncated"))) {
            // A truncated page must say where the next starts, and never send a listing back to a page it has given:
            // either would end it short or never end it.
            final var next = Errors.text(root, "NextContinuationToken");
            final var missing = next == null || next.isEmpty();
            if (missing || !seen.add(next)) {
                return Result.fail(Kind.IO, "S3 list of " + prefix + " returned a truncated page with "
                        + (missing ? "no" : "a repeated") + " continuation token");
            }
            token = next;
        }
        return Result.ok(entries);
    }

    /**
     * The location of a listed {@code key}, or Ok of null for a key a location cannot name: an object key ending in
     * {@code /} (a folder marker), or an empty, {@code .} or {@code ..} segment. A common prefix ({@code directory})
     * ends in {@code /}, which is dropped.
     */
    private Result<Location, ErrorDetails> child(final String key, final boolean directory, final boolean encoded) {
        if (key == null) {
            return Result.ok(null);
        }
        final var decoded = encoded ? Escapes.decode(key) : Result.<String, ErrorDetails>ok(key);
        if (!(decoded instanceof Ok<String, ErrorDetails>(var name))) {
            return unreadable(decoded.error().message()).cast();
        }
        if (name.endsWith("/") && !directory) {
            return Result.ok(null);
        }
        final var trimmed = name.endsWith("/") ? name.substring(0, name.length() - 1) : name;
        if (!trimmed.startsWith(start) || trimmed.length() == start.length()) {
            return Result.ok(null);
        }
        final var rest = trimmed.substring(start.length());
        for (final var segment : rest.split("/", -1)) {
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                return Result.ok(null);
            }
        }
        final var location = prefix.child(rest);
        return location.ok() ? location : Result.ok(null);
    }
}
