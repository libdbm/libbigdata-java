package com.libdbm.bigdata.storage.internal;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The path operations {@code Location} uses, for a POSIX or Windows path style, so a path normalizes, joins and
 * compares the same on every host, and the Windows behaviour can be tested on any host. It never touches the
 * filesystem.
 *
 * <p>{@link #isWithin} and {@link #same} go through {@link #relative}.
 */
public final class Paths {

    /**
     * POSIX paths, with {@code .} as the current directory.
     */
    public static final Paths POSIX = new Paths(Style.POSIX, ".");
    /**
     * Windows paths, with {@code .} as the current directory.
     */
    public static final Paths WINDOWS = new Paths(Style.WINDOWS, ".");
    /**
     * The host's paths, relative ones resolved against the working directory.
     */
    public static final Paths HOST = new Paths(Style.host(), System.getProperty("user.dir"));
    private final Style style;
    private final String current;
    private final String separator;

    private Paths(final Style style, final String current) {
        this.style = style;
        this.current = current;
        this.separator = style == Style.WINDOWS ? "\\" : "/";
    }

    /**
     * The paths of {@code style}.
     *
     * @param style the notation
     * @return {@link #POSIX} or {@link #WINDOWS}
     */
    public static Paths of(final Style style) {
        return style == Style.WINDOWS ? WINDOWS : POSIX;
    }

    private static boolean letter(final char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    /**
     * This instance's notation.
     *
     * @return the style
     */
    public Style style() {
        return style;
    }

    /**
     * The separator this style writes.
     *
     * @return {@code /} or {@code \}
     */
    public String separator() {
        return separator;
    }

    private boolean windows() {
        return style == Style.WINDOWS;
    }

    private boolean isSeparator(final char c) {
        return c == '/' || (windows() && c == '\\');
    }

    private boolean needsSeparator(final String path) {
        return !path.isEmpty() && !isSeparator(path.charAt(path.length() - 1));
    }

    // The Windows style checks only for '/' here, so a part starting with '\' still gets a separator.
    private boolean containsSeparator(final String path) {
        return path.contains("/");
    }

    private int rootLength(final String path) {
        if (path.isEmpty()) {
            return 0;
        }
        if (!windows()) {
            return path.charAt(0) == '/' ? 1 : 0;
        }
        if (path.charAt(0) == '/') {
            return 1;
        }
        if (path.charAt(0) == '\\') {
            if (path.length() < 2 || path.charAt(1) != '\\') {
                return 1;
            }
            // A network share: the server and share are part of the root.
            var index = path.indexOf('\\', 2);
            if (index > 0) {
                index = path.indexOf('\\', index + 1);
                if (index > 0) {
                    return index;
                }
            }
            return path.length();
        }
        if (path.length() < 3 || !letter(path.charAt(0)) || path.charAt(1) != ':' || !isSeparator(path.charAt(2))) {
            return 0;
        }
        return 3;
    }

    private boolean equal(final char a, final char b) {
        if (a == b) {
            return true;
        }
        if (!windows()) {
            return false;
        }
        if (a == '/') {
            return b == '\\';
        }
        if (a == '\\') {
            return b == '/';
        }
        if ((a ^ b) != 0x20) {
            return false;
        }
        final var lower = a | 0x20;
        return lower >= 'a' && lower <= 'z';
    }

    private boolean equal(final String a, final String b) {
        if (!windows()) {
            return a.equals(b);
        }
        if (a.length() != b.length()) {
            return false;
        }
        for (var i = 0; i < a.length(); i++) {
            if (!equal(a.charAt(i), b.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code path} has a root.
     *
     * @param path any path
     * @return true for {@code /x}, and on Windows also {@code C:\x}, {@code \\server\share} and {@code \x}
     */
    public boolean isAbsolute(final String path) {
        return rootLength(path) > 0;
    }

    /**
     * Whether {@code path} is rooted at the current drive rather than at a drive of its own.
     *
     * @param path any path
     * @return true only on Windows, for a path starting with a single separator ({@code \x})
     */
    public boolean isRootRelative(final String path) {
        return windows() && rootLength(path) == 1;
    }

    /**
     * {@code path} resolved against the current directory.
     *
     * @param path any path
     * @return {@code path} itself when it is absolute and not root-relative, otherwise it joined to the current
     * directory
     */
    public String absolute(final String path) {
        if (isAbsolute(path) && !isRootRelative(path)) {
            return path;
        }
        return join(current, path);
    }

    /**
     * The last part of {@code path}, ignoring trailing separators.
     *
     * @param path any path
     * @return the last part, the root for a bare root, or empty for an empty path
     */
    public String basename(final String path) {
        final var parsed = parse(path);
        parsed.trim();
        if (parsed.parts.isEmpty()) {
            return parsed.root == null ? "" : parsed.root;
        }
        return parsed.parts.getLast();
    }

    /**
     * {@link #basename} without its extension.
     *
     * @param path any path
     * @return the last part up to its last dot, or the whole part when the dot is its first character or absent
     */
    public String stem(final String path) {
        return parse(path).extension()[0];
    }

    /**
     * The extension of the last part of {@code path}.
     *
     * @param path any path
     * @return the extension with its dot ({@code .txt}), or empty when there is none
     */
    public String extension(final String path) {
        return parse(path).extension()[1];
    }

    /**
     * Everything in {@code path} before its last part.
     *
     * @param path any path
     * @return the enclosing path, the root for a root's child, or {@code .} for a single relative part
     */
    public String dirname(final String path) {
        final var parsed = parse(path);
        parsed.trim();
        if (parsed.parts.size() <= 1) {
            return parsed.root == null ? "." : parsed.root;
        }
        parsed.parts.removeLast();
        parsed.separators.removeLast();
        parsed.trim();
        return parsed.toString();
    }

    /**
     * {@code parts} joined with separators where needed. An absolute part discards everything before it; on Windows a
     * root-relative part keeps the drive and replaces the rest. Empty parts are ignored.
     *
     * @param parts the paths to join, in order
     * @return the joined path, not normalized
     */
    public String join(final String... parts) {
        final var out = new StringBuilder();
        var separate = false;
        var rooted = false;
        for (final var part : parts) {
            if (part.isEmpty()) {
                continue;
            }
            if (isRootRelative(part) && rooted) {
                final var parsed = parse(part);
                final var path = out.toString();
                parsed.root = path.substring(0, rootLength(path));
                if (needsSeparator(parsed.root)) {
                    parsed.separators.set(0, separator);
                }
                out.setLength(0);
                out.append(parsed);
            } else if (isAbsolute(part)) {
                rooted = !isRootRelative(part);
                out.setLength(0);
                out.append(part);
            } else {
                if (!containsSeparator(part.substring(0, 1)) && separate) {
                    out.append(separator);
                }
                out.append(part);
            }
            separate = needsSeparator(part);
        }
        return out.toString();
    }

    /**
     * The parts of {@code path}, with its root first.
     *
     * @param path any path
     * @return the root (when there is one) followed by each non-empty part
     */
    public List<String> split(final String path) {
        final var parsed = parse(path);
        final var parts = new ArrayList<String>();
        if (parsed.root != null) {
            parts.add(parsed.root);
        }
        for (final var part : parsed.parts) {
            if (!part.isEmpty()) {
                parts.add(part);
            }
        }
        return parts;
    }

    /**
     * {@code path} with {@code .} and empty parts removed, {@code ..} resolved where it can be, separators made
     * uniform and trailing separators dropped.
     *
     * @param path any path
     * @return the normal form; {@code .} for an empty path
     */
    public String normalize(final String path) {
        final var parsed = parse(path);
        parsed.normalize();
        return parsed.toString();
    }

    /**
     * The path from {@code from} to {@code path}. Both are made absolute against the current directory first.
     *
     * @param path the destination
     * @param from the starting directory
     * @return the relative path ({@code .} for the same place), {@code path} normalized when the roots differ, or
     * empty when there is no path between them
     */
    public Optional<String> relative(final String path, final String from) {
        final var start = absolute(from);
        if (!isAbsolute(start) && isAbsolute(path)) {
            return Optional.of(normalize(path));
        }
        final var target = !isAbsolute(path) || isRootRelative(path) ? absolute(path) : path;
        if (!isAbsolute(target) && isAbsolute(start)) {
            return Optional.empty();
        }
        final var source = parse(start);
        source.normalize();
        final var destination = parse(target);
        destination.normalize();
        if (!source.parts.isEmpty() && source.parts.getFirst().equals(".")) {
            return Optional.of(destination.toString());
        }
        if (!Objects.equals(source.root, destination.root)
                && (source.root == null || destination.root == null || !equal(source.root, destination.root))) {
            return Optional.of(destination.toString());
        }
        while (!source.parts.isEmpty() && !destination.parts.isEmpty()
                && equal(source.parts.getFirst(), destination.parts.getFirst())) {
            source.parts.removeFirst();
            source.separators.remove(1);
            destination.parts.removeFirst();
            destination.separators.remove(1);
        }
        if (!source.parts.isEmpty() && source.parts.getFirst().equals("..")) {
            return Optional.empty();
        }
        final var climbs = source.parts.size();
        destination.parts.addAll(0, Collections.nCopies(climbs, ".."));
        destination.separators.set(0, "");
        destination.separators.addAll(1, Collections.nCopies(climbs, separator));
        if (destination.parts.isEmpty()) {
            return Optional.of(".");
        }
        if (destination.parts.size() > 1 && destination.parts.getLast().equals(".")) {
            destination.parts.removeLast();
            destination.separators.removeLast();
            destination.separators.removeLast();
            destination.separators.add("");
        }
        destination.root = "";
        destination.trim();
        return Optional.of(destination.toString());
    }

    /**
     * Whether {@code child} lies strictly below {@code parent}.
     *
     * @param parent the enclosing path
     * @param child  the path to test
     * @return true when {@code child} is below {@code parent}; false for the same path
     */
    public boolean isWithin(final String parent, final String child) {
        return relation(parent, child) == Relation.WITHIN;
    }

    /**
     * Whether two paths name the same place.
     *
     * @param a one path
     * @param b the other path
     * @return true when they normalize to the same path, compared case-insensitively on Windows
     */
    public boolean same(final String a, final String b) {
        return relation(a, b) == Relation.EQUAL;
    }

    private Relation relation(final String parent, final String child) {
        var outer = parent;
        var inner = child;
        final var outerAbsolute = isAbsolute(outer);
        final var innerAbsolute = isAbsolute(inner);
        if (outerAbsolute && !innerAbsolute) {
            inner = absolute(inner);
            if (isRootRelative(outer)) {
                outer = absolute(outer);
            }
        } else if (innerAbsolute && !outerAbsolute) {
            outer = absolute(outer);
            if (isRootRelative(inner)) {
                inner = absolute(inner);
            }
        } else if (innerAbsolute) {
            if (isRootRelative(inner) && !isRootRelative(outer)) {
                inner = absolute(inner);
            } else if (isRootRelative(outer) && !isRootRelative(inner)) {
                outer = absolute(outer);
            }
        }
        final var found = relative(inner, outer);
        if (found.isEmpty()) {
            return Relation.DIFFERENT;
        }
        final var path = found.get();
        if (isAbsolute(path)) {
            return Relation.DIFFERENT;
        }
        if (path.equals(".")) {
            return Relation.EQUAL;
        }
        if (path.equals("..")) {
            return Relation.DIFFERENT;
        }
        return path.length() >= 3 && path.startsWith("..") && isSeparator(path.charAt(2)) ? Relation.DIFFERENT
                : Relation.WITHIN;
    }

    private Parsed parse(final String path) {
        final var length = rootLength(path);
        final var root = length > 0 ? path.substring(0, length) : null;
        final var rest = root == null ? path : path.substring(length);
        final var parts = new ArrayList<String>();
        final var separators = new ArrayList<String>();
        var start = 0;
        if (!rest.isEmpty() && isSeparator(rest.charAt(0))) {
            separators.add(rest.substring(0, 1));
            start = 1;
        } else {
            separators.add("");
        }
        for (var i = start; i < rest.length(); i++) {
            if (isSeparator(rest.charAt(i))) {
                parts.add(rest.substring(start, i));
                separators.add(rest.substring(i, i + 1));
                start = i + 1;
            }
        }
        if (start < rest.length()) {
            parts.add(rest.substring(start));
            separators.add("");
        }
        return new Parsed(root, parts, separators);
    }

    /**
     * A path notation.
     */
    public enum Style {
        /**
         * {@code /}-separated, rooted at {@code /}.
         */
        POSIX,
        /**
         * {@code \}- or {@code /}-separated, rooted at a drive ({@code C:\}), a share ({@code \\server\share}) or a
         * separator (root-relative).
         */
        WINDOWS;

        /**
         * The host's style.
         *
         * @return {@link #WINDOWS} on Windows, {@link #POSIX} elsewhere
         */
        public static Style host() {
            return System.getProperty("os.name", "").startsWith("Windows") ? WINDOWS : POSIX;
        }
    }

    private enum Relation {
        WITHIN, EQUAL, DIFFERENT
    }

    /**
     * A parsed path: a root, the parts, and the separator before each part plus a trailing one.
     */
    private final class Parsed {

        String root;
        List<String> parts;
        List<String> separators;

        Parsed(final String root, final List<String> parts, final List<String> separators) {
            this.root = root;
            this.parts = parts;
            this.separators = separators;
        }

        /**
         * Removes the trailing separators.
         */
        void trim() {
            while (!parts.isEmpty() && parts.getLast().isEmpty()) {
                parts.removeLast();
                separators.removeLast();
            }
            if (!separators.isEmpty()) {
                separators.set(separators.size() - 1, "");
            }
        }

        void normalize() {
            var climbs = 0;
            final var kept = new ArrayList<String>();
            for (final var part : parts) {
                if (part.equals(".") || part.isEmpty()) {
                    continue;
                }
                if (part.equals("..")) {
                    if (kept.isEmpty()) {
                        climbs++;
                    } else {
                        kept.removeLast();
                    }
                } else {
                    kept.add(part);
                }
            }
            if (root == null) {
                kept.addAll(0, Collections.nCopies(climbs, ".."));
            }
            if (kept.isEmpty() && root == null) {
                kept.add(".");
            }
            parts = kept;
            separators = new ArrayList<>(Collections.nCopies(kept.size() + 1, separator));
            if (root == null || kept.isEmpty() || !needsSeparator(root)) {
                separators.set(0, "");
            }
            if (root != null && windows()) {
                root = root.replace('/', '\\');
            }
            trim();
        }

        /**
         * The name without and with its extension, of the last non-empty part.
         */
        String[] extension() {
            String file = null;
            for (final var part : parts) {
                if (!part.isEmpty()) {
                    file = part;
                }
            }
            if (file == null) {
                return new String[]{"", ""};
            }
            if (file.equals("..")) {
                return new String[]{"..", ""};
            }
            final var dot = file.lastIndexOf('.');
            if (dot <= 0) {
                return new String[]{file, ""};
            }
            return new String[]{file.substring(0, dot), file.substring(dot)};
        }

        @Override
        public String toString() {
            final var out = new StringBuilder();
            if (root != null) {
                out.append(root);
            }
            for (var i = 0; i < parts.size(); i++) {
                out.append(separators.get(i)).append(parts.get(i));
            }
            out.append(separators.getLast());
            return out.toString();
        }
    }
}
