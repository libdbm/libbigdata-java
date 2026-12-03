package com.libdbm.bigdata.format.iceberg.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.iceberg.IcebergBackend;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.Storage;
import com.libdbm.bigdata.storage.internal.Staging;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * Snapshot expiry. The pruned metadata is published first, through the options' backend, and only then are
 * the files that only expired snapshots reach deleted, so a failure never leaves the table naming a deleted file.
 * Failures throw a {@link Malformed} inside and are Errs at {@link #expire}.
 */
public final class Expiry {

    /**
     * The most undeletable files an IO failure names.
     */
    private static final int NAMED = 5;

    private Expiry() {
    }

    /**
     * Expires the snapshots of the table at {@code root} that neither {@code retain} nor {@code before} nor a ref
     * protects ({@code survivors}), then deletes the files only they reach. Nothing to expire returns 0 without
     * committing. The survivors are re-derived against the version the commit claims, so a concurrent commit is
     * never pruned on a stale view.
     *
     * @param storage where the table is
     * @param root    the table's root, absolute
     * @param options the backend, whether paths may leave the root, the Avro caps, the ceiling and
     *                {@link IcebergOptions#oversized}
     * @param retain  the newest snapshots kept, at least 1
     * @param before  snapshots at or after this time are kept; null for none
     * @return the number of snapshots expired, or the failure: MISSING "Cannot expire snapshots: no Iceberg table at
     * &lt;root&gt;"; CONFLICT when the table vanished mid-commit or the commit lost; CORRUPT when a snapshot's
     * manifest list or manifest is missing (nothing deleted); DENIED for a file outside the root without
     * {@code external}; IO when files could not be deleted after the expiry committed
     */
    public static Result<Integer, ErrorDetails> expire(final Storage storage, final Location root,
            final IcebergOptions options, final int retain, final Instant before) {
        return Malformed.capture(() -> run(storage, root, options, retain, before));
    }

    private static int run(final Storage storage, final Location root, final IcebergOptions options,
            final int retain, final Instant before) {
        final var backend = Backends.of(options, storage);
        final var existing = Malformed.unwrap(backend.current(storage, root, options.oversized())).orElseThrow(
                () -> new Malformed(new ErrorDetails(Kind.MISSING, "Cannot expire snapshots: no Iceberg table at "
                        + root)));
        // Nothing to expire: return without committing, so scheduled maintenance does not publish a version each
        // run. The survivors are a pure function of the metadata, so the commit's re-derivation agrees.
        final var present = Metadata.objects(existing.json(), "snapshots", root.toString());
        if (survivors(existing.json(), present, retain, before).size() == present.size()) {
            return 0;
        }
        final var commits = new Commits(storage, root, options);
        // What the last attempt of the commit expired, and the files only those snapshots reach.
        final var expired = new ArrayList<Map<String, Object>>();
        final var doomed = new LinkedHashSet<Location>();
        final IcebergBackend.Build build = (previous, version) -> Malformed.capture(() -> {
            expired.clear();
            doomed.clear();
            final var metadata = previous.orElseThrow(() -> new Malformed(new ErrorDetails(Kind.CONFLICT,
                    "Cannot expire snapshots: the Iceberg table at " + root + " disappeared mid-commit")));
            final var json = metadata.json();
            // Paths placed lexically under the table's recorded location, with no storage call a file.
            final var home = Paths.Home.of(storage, root, json, options.external());
            final var all = Metadata.objects(json, "snapshots", root.toString());
            final var keep = survivors(json, all, retain, before);
            // By identity: two snapshots may hold equal maps.
            final var kept = Collections.newSetFromMap(new IdentityHashMap<Map<String, Object>, Boolean>());
            kept.addAll(keep);
            all.stream().filter(snapshot -> !kept.contains(snapshot)).forEach(expired::add);
            if (expired.isEmpty()) {
                // A concurrent expiry got here first: publish the current metadata unchanged.
                return commits.publish(new LinkedHashMap<>(json));
            }
            // Reachability, computed while both sets still exist. One cache across both loops, so a manifest carried
            // forward by many snapshots is read once.
            final var cache = new HashMap<Location, Set<Location>>();
            final var live = new HashSet<Location>();
            keep.forEach(snapshot -> live.addAll(reachable(storage, root, options, home, snapshot, cache)));
            for (final var snapshot : expired) {
                reachable(storage, root, options, home, snapshot, cache).stream().filter(file -> !live.contains(file))
                        .forEach(doomed::add);
            }
            final var pruned = new LinkedHashMap<>(json);
            pruned.put("snapshots", keep);
            pruned.put("metadata-log", Commits.log(metadata));
            // The Iceberg specification asks each metadata file to update this.
            pruned.put("last-updated-ms", Math.max(System.currentTimeMillis(),
                    Commits.whole(json, "last-updated-ms", 0L, root.toString())));
            final var retained = new HashSet<>();
            keep.forEach(snapshot -> retained.add(snapshot.get("snapshot-id")));
            if (json.get("snapshot-log") instanceof List<?> log) {
                pruned.put("snapshot-log", log.stream().filter(entry -> entry instanceof Map<?, ?> map
                        && retained.contains(map.get("snapshot-id"))).toList());
            }
            return commits.publish(pruned);
        });
        Malformed.unwrap(backend.commit(storage, root, build, options.oversized()));
        // The pruned metadata is live; nothing reaches these files any more. A failure to delete one is reported, as
        // the staging cleanup is, rather than silently orphaning it: the expiry itself has committed.
        final var failed = Staging.discard(storage, doomed);
        if (!failed.isEmpty()) {
            throw new Malformed(new ErrorDetails(Kind.IO, "Expired " + expired.size() + " snapshot(s) on " + root
                    + ", but " + failed.size() + " of their files could not be deleted and are now orphaned: "
                    + String.join(", ", failed.subList(0, Math.min(NAMED, failed.size())))));
        }
        return expired.size();
    }

    /**
     * The snapshots {@code retain} and {@code before} protect, in their order in {@code all}. The newest {@code retain}
     * by {@code timestamp-ms} (not by position: the array need not be chronological; equal times keep array order, and
     * a missing time ranks oldest), every snapshot at or after {@code before}, the current snapshot, and every snapshot
     * a ref names: a tag's, and a branch's head with its ancestors up to its {@code min-snapshots-to-keep} (1 by
     * default), so no ref is left naming a deleted snapshot.
     *
     */
    private static List<Map<String, Object>> survivors(final Map<String, Object> json,
            final List<Map<String, Object>> all, final int retain, final Instant before) {
        final var ranked = IntStream.range(0, all.size()).boxed().sorted(Comparator
                .<Integer>comparingLong(i -> stamp(all.get(i))).thenComparingInt(i -> i)).toList();
        final var newest = new HashSet<>(ranked.subList(Math.max(0, ranked.size() - retain), ranked.size()));
        final var ids = new HashMap<Object, Map<String, Object>>();
        all.forEach(snapshot -> ids.put(snapshot.get("snapshot-id"), snapshot));
        final var named = new HashSet<>();
        if (json.get("refs") instanceof Map<?, ?> refs) {
            for (final var value : refs.values()) {
                if (!(value instanceof Map<?, ?> ref)) {
                    continue;
                }
                final var depth = "branch".equals(ref.get("type"))
                        && ref.get("min-snapshots-to-keep") instanceof Number keep ? keep.longValue() : 1L;
                var id = ref.get("snapshot-id");
                for (var n = 0L; n < depth && ids.containsKey(id); n++) {
                    named.add(id);
                    id = ids.get(id).get("parent-snapshot-id");
                }
            }
        }
        final var cutoff = before == null ? null : before.toEpochMilli();
        final var current = json.get("current-snapshot-id");
        final var kept = new ArrayList<Map<String, Object>>();
        for (var i = 0; i < all.size(); i++) {
            final var snapshot = all.get(i);
            final var id = snapshot.get("snapshot-id");
            if (newest.contains(i) || named.contains(id) || (cutoff != null && stamp(snapshot) >= cutoff)
                    || (current instanceof Number number && number.longValue() != -1 && Objects.equals(id, current))) {
                kept.add(snapshot);
            }
        }
        return kept;
    }

    /**
     * A snapshot's {@code timestamp-ms}, 0 when it has none.
     */
    private static long stamp(final Map<String, Object> snapshot) {
        return snapshot.get("timestamp-ms") instanceof Number number ? number.longValue() : 0L;
    }

    /**
     * Every file {@code snapshot} reaches: its manifest list, the list's manifests and every data and delete file
     * they name, DELETED entries included (an older retained snapshot may still count them live). A
     * version 1 snapshot's inline {@code manifests} count too, so an expiry never deletes a file a snapshot with no
     * list still reaches. Over-collecting only spares a file.
     */
    private static Set<Location> reachable(final Storage storage, final Location root, final IcebergOptions options,
            final Paths.Home home, final Map<String, Object> snapshot, final Map<Location, Set<Location>> cache) {
        final var reached = new HashSet<Location>();
        final var name = root.toString();
        if (!(snapshot.get("manifest-list") instanceof String list)) {
            if (snapshot.get("manifests") != null) {
                for (final var manifest : Manifests.inline(snapshot, name)) {
                    reached.addAll(manifest(storage, root, options, home, located(home, manifest.path()), cache));
                }
            }
            return reached;
        }
        final var path = located(home, list);
        if (Malformed.unwrap(storage.stat(path)).isEmpty()) {
            // Deleting on an unprovable reachability is how an expiry destroys a live table.
            throw Malformed.corrupt("Iceberg snapshot " + snapshot.get("snapshot-id") + " references manifest list "
                    + list + " but that file is missing, so the files it reaches cannot be determined (corrupt "
                    + "metadata) in " + root);
        }
        reached.add(path);
        try (var manifests = Manifests.list(storage, path, options.avro())) {
            manifests.toList().forEach(manifest -> reached.addAll(manifest(storage, root, options, home,
                    located(home, manifest.path()), cache)));
        }
        return reached;
    }

    /**
     * The files one manifest reaches, itself and every file it names, read once per expiry through {@code cache}.
     * A missing manifest fails closed, as a missing manifest list does.
     */
    private static Set<Location> manifest(final Storage storage, final Location root, final IcebergOptions options,
            final Paths.Home home, final Location path, final Map<Location, Set<Location>> cache) {
        final var cached = cache.get(path);
        if (cached != null) {
            return cached;
        }
        if (Malformed.unwrap(storage.stat(path)).isEmpty()) {
            throw Malformed.corrupt("Iceberg manifest list references manifest " + path + " but that file is "
                    + "missing, so the files it reaches cannot be determined (corrupt metadata) in " + root);
        }
        final var files = new HashSet<Location>();
        files.add(path);
        try (var entries = Manifests.entries(storage, path, options.avro(), 0)) {
            entries.toList().forEach(entry -> files.add(located(home, entry.file().path())));
        }
        cache.put(path, files);
        return files;
    }

    /**
     * The table's file {@code path} names: placed under its home, then confined as a file to delete is.
     */
    private static Location located(final Paths.Home home, final String path) {
        return home.opened(home.place(path));
    }
}
