package org.libdbm.bigdata.format.iceberg.internal;

import org.libdbm.bigdata.core.ErrorDetails;
import org.libdbm.bigdata.core.Kind;
import org.libdbm.bigdata.core.Ok;
import org.libdbm.bigdata.core.internal.Malformed;
import org.libdbm.bigdata.storage.Location;
import org.libdbm.bigdata.storage.Storage;
import org.libdbm.bigdata.storage.internal.References;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The paths Iceberg metadata records, to and from locations, for the reader and the writer. Iceberg records
 * absolute URIs, written literally (not percent-encoded), so a table copied to another place still names its old
 * one; a path is re-rooted at the table whenever the table holds the file.
 */
public final class Paths {

    /**
     * The host's path rules; the simple name is this class's own.
     */
    private static final org.libdbm.bigdata.storage.internal.Paths HOST =
            org.libdbm.bigdata.storage.internal.Paths.HOST;

    /**
     * The table's own directories a relocated path is re-rooted at, in the order tried.
     */
    private static final List<String> MARKERS = List.of("/metadata/", "/data/");

    private Paths() {
    }

    /**
     * {@code location} as Iceberg metadata records it: an absolute URI ({@code file:///t/data/f.parquet},
     * {@code s3://bucket/t/data/f.parquet}).
     *
     * @param location the location, absolute when local (see {@link #absolute})
     * @return the URI text
     */
    public static String reference(final Location location) {
        return location.scheme().equals("file") ? References.fileURI(location.path(), HOST) : location.toString();
    }

    /**
     * {@code location} with a relative local path made absolute against the current directory, since Iceberg
     * metadata records absolute locations (the table {@code location} among them).
     *
     * @param location any location
     * @return the location, absolute when local
     */
    public static Location absolute(final Location location) {
        return location.scheme().equals("file") ? Location.file(HOST.absolute(location.path())) : location;
    }

    /**
     * The location {@code path}, as table metadata recorded it, names under the table at {@code root}: the one
     * resolver of the reader and the writer (and so of what an expiry deletes).
     * The table's own file comes first: a path is re-rooted at {@code root} by the part after its last
     * {@code /metadata/}, else its last {@code /data/} (the table's own directory, even below a directory of the same
     * name), and a candidate is taken only when it exists, so a copied table never reaches the original's files and a
     * file that is truly missing is reported at the path it claimed.
     *
     * @param storage where the table is
     * @param root    the table's root
     * @param path    the recorded path
     * @return the location, unconfined
     * @throws Malformed CORRUPT for a {@code file:} URI on another host (nothing this library can address) or a path
     *                   that is not a valid location; DENIED for a relative path that climbs out of an object-store root; or
     *                   the storage's failure
     */
    public static Location resolve(final Storage storage, final Location root, final String path) {
        final var raw = Malformed.unwrap(root.resolve(path, false)).orElseThrow(
                () -> Malformed.corrupt("Iceberg path \"" + path + "\" names a file on another host"));
        // The table's own file first: a copied or moved table's metadata still names the original's paths, and the
        // original may still be there, so reading, writing or expiring through those paths would reach into it.
        // A local path on Windows is written with backslashes: searched with '/', as the markers and child() take it.
        final var text = raw.scheme().equals("file") ? raw.path().replace(HOST.separator(), "/") : raw.path();
        for (final var marker : MARKERS) {
            final var index = text.lastIndexOf(marker);
            if (index >= 0 && root.child(text.substring(index + 1)) instanceof Ok<Location, ErrorDetails>(var found)
                    && exists(storage, root, found)) {
                return found;
            }
        }
        return raw;
    }

    /**
     * Whether {@code location} is on the table's storage and exists there.
     */
    private static boolean exists(final Storage storage, final Location root, final Location location) {
        return location.scheme().equals(root.scheme()) && location.authority().equals(root.authority())
                && Malformed.unwrap(storage.stat(location)).isPresent();
    }

    /**
     * {@code path} {@linkplain #resolve resolved} and confined to {@code root} by {@link Storage#confined} unless
     * {@code external}, for the reader and the writer alike, so a manifest naming a file outside the table can
     * never have it read or, in an expiry, deleted.
     *
     * @param storage  where the table is
     * @param root     the table's root
     * @param path     the recorded path
     * @param external whether paths outside {@code root} are permitted
     * @return the location to read
     * @throws Malformed DENIED for a path outside {@code root} without {@code external}, UNSUPPORTED for one on
     *                   another storage with it, or as {@link #resolve} fails
     */
    public static Location confined(final Storage storage, final Location root, final String path,
                                    final boolean external) {
        return Malformed.unwrap(Storage.confined(storage, root, resolve(storage, root, path), path, external));
    }

    /**
     * The failure of a local-catalog or file-lock backend given a table on a storage other than local files.
     *
     * @param storage the table's storage
     * @param root    the table's root
     * @return the UNSUPPORTED failure
     */
    public static ErrorDetails unsupported(final Storage storage, final Location root) {
        return new ErrorDetails(Kind.UNSUPPORTED, "This Iceberg backend needs a local table; " + root + " is on "
                + storage.scheme() + " storage");
    }

    /**
     * Where a plan places the paths its metadata names. A path under the table's recorded {@code location} is re-rooted
     * lexically, the same suffix under the table's canonical root, never stat'ed: the table may have been moved or
     * copied, and a stat a path would cost a storage call for each of a plan's files. Any other path is resolved and
     * confined as {@link #confined} does. A placed path is confined, through any symlink, when its file is opened
     * ({@link #opened}).
     *
     * @param storage   where the table is
     * @param root      the table's root
     * @param written   the table's location as its metadata records it, resolved against {@code root}, or null when
     *                  it records none
     * @param canonical {@code root} in its canonical form ({@link Storage#confine}), resolved once; {@code root}
     *                  itself when paths may leave it
     * @param external  whether paths outside {@code root} are permitted
     */
    public record Home(Storage storage, Location root, Location written, Location canonical, boolean external) {

        /**
         * The home of the table at {@code root} whose metadata is {@code json}.
         *
         * @param storage  where the table is
         * @param root     the table's root
         * @param json     the metadata
         * @param external whether paths outside {@code root} are permitted
         * @return the home
         * @throws Malformed as the storage fails to confine {@code root}
         */
        public static Home of(final Storage storage, final Location root, final Map<String, Object> json,
                              final boolean external) {
            Location written = null;
            if (json.get("location") instanceof String recorded && !recorded.isEmpty()
                    && root.resolve(recorded, false) instanceof Ok<Optional<Location>, ErrorDetails>(var found)) {
                written = found.orElse(null);
            }
            final var canonical = external ? root : Malformed.unwrap(storage.confine(root, root));
            return new Home(storage, root, written, canonical, external);
        }

        /**
         * The location of {@code path}, as the metadata recorded it: under {@link #written}, the same suffix under
         * {@link #canonical}, with no storage call; otherwise {@link #confined}.
         *
         * @param path the recorded path
         * @return the location
         * @throws Malformed as {@link #confined} fails
         */
        public Location place(final String path) {
            if (written != null) {
                final var raw = Malformed.unwrap(root.resolve(path, false)).orElse(null);
                // A resolved path is normalized, so its suffix holds no "..": the child lies within the table.
                final var rest = raw == null ? Optional.<String>empty() : written.within(raw);
                if (rest.isPresent()) {
                    return rest.get().isEmpty() ? canonical : Malformed.unwrap(canonical.child(rest.get()));
                }
            }
            return confined(storage, root, path, external);
        }

        /**
         * {@code location}, a location {@link #place} gave, confined as its file is opened: through any symlink, as
         * the storage's confinement checks it.
         *
         * @param location the location
         * @return the location to open
         * @throws Malformed DENIED for a location outside the root without {@link #external}
         */
        public Location opened(final Location location) {
            return Malformed.unwrap(Storage.confined(storage, root, location, location.toString(), external));
        }
    }
}
