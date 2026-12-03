package com.libdbm.bigdata.sql.internal;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Regular expressions as DuckDB's RE2 reads them, matched in time linear in the text. A Pike VM: every thread advances
 * one character at a time, and two threads at one instruction are one, so no pattern can make a match run away. The
 * syntax is RE2's without Unicode classes: literals and escapes, {@code .}, classes with ranges, {@code [:alpha:]}
 * names and {@code \d \w \s} (ASCII, as RE2's), anchors {@code ^ $ \A \z \b \B}, groups {@code ( )}, {@code (?: )} and
 * {@code (?P<name> )}, alternation, and {@code * + ? {n} {n,} {n,m}}, greedy or lazy ({@code ?} after). Flags
 * {@code (?i)}, {@code (?s)}, {@code (?m)} and {@code (?U)} apply inline. Backreferences and lookaround, which RE2
 * lacks, are errors.
 *
 * <p>Text and positions are code points: {@link #find} takes a string's {@code codePoints()}, so a surrogate pair is
 * one character. Engine-internal, not a public API.
 */
public final class Regex {

    /**
     * The longest pattern a regex takes, in characters.
     */
    public static final int MAX_PATTERN = 4096;

    /**
     * The most instructions a compiled regex has: a counted repetition is that many copies of its body.
     */
    public static final int MAX_PROGRAM = 100_000;

    /**
     * A repetition count above this is an error, as in RE2.
     */
    public static final int MAX_REPEAT = 1000;

    private static final int[] WORD = {0x30, 0x39, 0x41, 0x5A, 0x5F, 0x5F, 0x61, 0x7A};
    private static final int[] SPACE = {0x09, 0x0A, 0x0C, 0x0D, 0x20, 0x20};
    private static final int[] DIGIT = {0x30, 0x39};

    private final List<Instruction> program;
    private final int groups;

    private Regex(final List<Instruction> program, final int groups) {
        this.program = program;
        this.groups = groups;
    }

    /**
     * {@code pattern} compiled with no flags set.
     *
     * @param pattern the pattern, not null
     * @return the regex, or an INVALID Err saying why the pattern is bad, as RE2's errors do
     */
    public static Result<Regex, ErrorDetails> compile(final String pattern) {
        return compile(pattern, false, false);
    }

    /**
     * {@code pattern} compiled; {@code ignoreCase} and {@code dotAll} set the {@code i} and {@code s} flags for the
     * whole pattern.
     *
     * @param pattern    the pattern, not null
     * @param ignoreCase whether letters match either case
     * @param dotAll     whether {@code .} matches a newline
     * @return the regex, or an INVALID Err saying why the pattern is bad, as RE2's errors do
     */
    public static Result<Regex, ErrorDetails> compile(final String pattern, final boolean ignoreCase,
            final boolean dotAll) {
        final var runes = pattern.codePoints().toArray();
        if (runes.length > MAX_PATTERN) {
            return Result.fail(Kind.INVALID, "A regular expression is limited to " + MAX_PATTERN + " characters");
        }
        try {
            final var parser = new Parser(runes, ignoreCase, dotAll);
            final var node = parser.parse();
            final var compiler = new Compiler();
            compiler.program.add(new Save(0));
            compiler.emit(node);
            compiler.program.add(new Save(1));
            compiler.program.add(new Match());
            return Result.ok(new Regex(List.copyOf(compiler.program), parser.groups));
        } catch (final Failure failure) {
            return Result.fail(Kind.INVALID, failure.getMessage());
        }
    }

    private static boolean word(final int c) {
        return (c >= 0x30 && c <= 0x39) || (c >= 0x41 && c <= 0x5A) || (c >= 0x61 && c <= 0x7A) || c == 0x5F;
    }

    /**
     * Inclusive {@code ranges} sorted and merged, as {@link Consume} needs them.
     */
    private static int[] normal(final int[] ranges) {
        final var pairs = new ArrayList<int[]>();
        for (var i = 0; i < ranges.length; i += 2) {
            pairs.add(new int[]{ranges[i], ranges[i + 1]});
        }
        pairs.sort((a, b) -> Integer.compare(a[0], b[0]));
        final var out = new ArrayList<Integer>();
        for (final var pair : pairs) {
            if (!out.isEmpty() && pair[0] <= out.getLast() + 1) {
                if (pair[1] > out.getLast()) {
                    out.set(out.size() - 1, pair[1]);
                }
            } else {
                out.add(pair[0]);
                out.add(pair[1]);
            }
        }
        return out.stream().mapToInt(Integer::intValue).toArray();
    }

    /**
     * {@code ranges} with the other case of each ASCII and Latin letter in them.
     */
    private static int[] folded(final int[] ranges) {
        final var out = new ArrayList<Integer>();
        for (final var value : ranges) {
            out.add(value);
        }
        for (var i = 0; i < ranges.length; i += 2) {
            final var low = ranges[i];
            final var high = ranges[i + 1];
            // Wide ranges are folded by their ASCII part, the rest by value.
            final var to = high - low > 0x2FF ? low + 0x2FF : high;
            for (var c = low; c <= to; c++) {
                final var text = Character.toString(c);
                for (final var other : List.of(text.toLowerCase(Locale.ROOT), text.toUpperCase(Locale.ROOT))) {
                    if (other.codePointCount(0, other.length()) == 1 && other.codePointAt(0) != c) {
                        out.add(other.codePointAt(0));
                        out.add(other.codePointAt(0));
                    }
                }
            }
        }
        return normal(out.stream().mapToInt(Integer::intValue).toArray());
    }

    /**
     * The number of capturing groups, the whole match not counted.
     *
     * @return the group count
     */
    public int groups() {
        return groups;
    }

    /**
     * Whether {@code text} has a match anywhere.
     *
     * @param text the text's code points, not null
     * @return whether the regex matches somewhere in it
     */
    public boolean matches(final int[] text) {
        return matches(text, false);
    }

    /**
     * Whether {@code text} has a match, starting at its first position when {@code anchored}: as
     * {@link #find(int[], int, boolean, int)}, without recording where the match and its groups are.
     *
     * @param text     the text's code points, not null
     * @param anchored whether only a match starting at the text's start counts
     * @return whether the regex matches
     */
    public boolean matches(final int[] text, final boolean anchored) {
        return run(text, 0, anchored, -1, false) != null;
    }

    /**
     * The first match in {@code text} at or after {@code start}, as {@link #find(int[], int, boolean, int)} with no
     * anchor and every empty match counted.
     *
     * @param text  the text's code points, not null
     * @param start the first position a match may start at
     * @return the match's slots, or null when there is none
     */
    public int[] find(final int[] text, final int start) {
        return find(text, start, false, -1);
    }

    /**
     * The first match in {@code text} at or after {@code start}, leftmost and with the priority RE2 (and Perl) give
     * alternatives and repetitions: the start and end of the match, then of each group (-1 for a group that did not
     * take part), as code point positions.
     *
     * @param text     the text's code points, not null
     * @param start    the first position a match may start at
     * @param anchored whether only a match starting at {@code start} counts
     * @param empty    the position at which an empty match does not count, or -1 for none
     * @return the match's {@code 2 * (groups() + 1)} slots, or null when there is none; past the query's deadline it
     * ends as {@link Deadline#step} ends a loop, so a caller under a deadline runs it in {@link Deadline#bounded}
     */
    public int[] find(final int[] text, final int start, final boolean anchored, final int empty) {
        return run(text, start, anchored, empty, true);
    }

    /**
     * As {@link #find(int[], int, boolean, int)}; without {@code track}, every thread shares one array of captures
     * that no instruction writes, so the answer says only whether there is a match.
     */
    private int[] run(final int[] text, final int start, final boolean anchored, final int empty,
            final boolean track) {
        final var slots = 2 * (groups + 1);
        // Pushed at most twice for each instruction an add reaches: an add's stack, shared by every add of this run.
        final var stack = new Stack(2 * program.size() + 1);
        final var untracked = track ? null : new int[slots];
        if (untracked != null) {
            Arrays.fill(untracked, -1);
        }
        // A long text against a large program runs a long time in this one call: its steps check the deadline.
        var steps = 0L;
        var current = new Threads(program.size());
        var next = new Threads(program.size());
        int[] matched = null;
        for (var at = start; at <= text.length; at++) {
            if (matched == null && (!anchored || at == start)) {
                var fresh = untracked;
                if (fresh == null) {
                    fresh = new int[slots];
                    Arrays.fill(fresh, -1);
                }
                add(current, 0, fresh, text, at, stack, track);
            }
            if (current.size() == 0) {
                // No thread left: done once matched or anchored, else the next position starts one.
                if (matched != null || anchored) {
                    break;
                }
                current.clear();
                continue;
            }
            final var character = at < text.length ? text[at] : -1;
            for (var thread = 0; thread < current.size(); thread++) {
                Deadline.step(++steps);
                final var counter = current.counters[thread];
                final var captures = current.captures[thread];
                switch (program.get(counter)) {
                    case Match match -> {
                        if (captures[0] == at && at == empty) {
                            continue;
                        }
                        matched = captures;
                        // Every thread after this one has a lower priority.
                        thread = current.size();
                    }
                    case Consume consume -> {
                        if (character >= 0 && consume.accepts(character)) {
                            add(next, counter + 1, captures, text, at + 1, stack, track);
                        }
                    }
                    default -> throw new IllegalStateException("unreachable: an unconsumed instruction");
                }
            }
            final var swap = current;
            swap.clear();
            current = next;
            next = swap;
        }
        return matched;
    }

    /**
     * Add the thread at {@code start}, following every instruction that consumes no character, to {@code list} for
     * position {@code at}; one already there is not added again, which is what keeps a match linear.
     */
    private void add(final Threads list, final int start, final int[] initial, final int[] text, final int at,
            final Stack stack, final boolean track) {
        stack.push(start, initial);
        while (stack.size > 0) {
            stack.size--;
            final var counter = stack.counters[stack.size];
            final var captures = stack.captures[stack.size];
            if (!list.mark(counter)) {
                continue;
            }
            switch (program.get(counter)) {
                case Jump jump -> stack.push(jump.to(), captures);
                case Split split -> {
                    // The second is pushed first so the first is followed first.
                    stack.push(split.second(), captures);
                    stack.push(split.first(), captures);
                }
                case Save save -> {
                    if (track) {
                        final var copy = captures.clone();
                        copy[save.slot()] = at;
                        stack.push(counter + 1, copy);
                    } else {
                        stack.push(counter + 1, captures);
                    }
                }
                case Assert assertion -> {
                    if (assertion.kind().holds(text, at)) {
                        stack.push(counter + 1, captures);
                    }
                }
                default -> list.add(counter, captures);
            }
        }
    }

    /**
     * A zero-width assertion.
     */
    private enum Anchor {
        TEXT_START, TEXT_END, LINE_START, LINE_END, WORD, NOT_WORD;

        private static boolean boundary(final int[] text, final int at) {
            final var before = at > 0 && word(text[at - 1]);
            final var after = at < text.length && word(text[at]);
            return before != after;
        }

        boolean holds(final int[] text, final int at) {
            return switch (this) {
                case TEXT_START -> at == 0;
                case TEXT_END -> at == text.length;
                case LINE_START -> at == 0 || text[at - 1] == 0x0A;
                case LINE_END -> at == text.length || text[at] == 0x0A;
                case WORD -> boundary(text, at);
                case NOT_WORD -> !boundary(text, at);
            };
        }
    }

    /**
     * A compiled instruction.
     */
    private sealed interface Instruction permits Match, Jump, Split, Save, Assert, Consume {
    }

    /**
     * A parsed pattern.
     */
    private sealed interface Node permits Empty, Set, Anchored, Group, Sequence, Choice, Repeat {
    }

    /**
     * The instructions an add has still to follow, each with its captures.
     */
    private static final class Stack {
        private final int[] counters;
        private final int[][] captures;
        private int size;

        Stack(final int length) {
            counters = new int[length];
            captures = new int[length][];
        }

        void push(final int counter, final int[] capture) {
            counters[size] = counter;
            captures[size++] = capture;
        }
    }

    /**
     * The threads at one position: their instructions in priority order, each with its captures.
     */
    private static final class Threads {
        private final int[] seen;
        private int[] counters;
        private int[][] captures;
        private int size;
        private int generation = 1;

        Threads(final int length) {
            seen = new int[length];
            counters = new int[Math.min(length, 16)];
            captures = new int[counters.length][];
        }

        int size() {
            return size;
        }

        /**
         * Whether {@code counter} was unvisited at this position, marking it visited.
         */
        boolean mark(final int counter) {
            if (seen[counter] == generation) {
                return false;
            }
            seen[counter] = generation;
            return true;
        }

        void add(final int counter, final int[] capture) {
            if (size == counters.length) {
                counters = Arrays.copyOf(counters, 2 * size);
                captures = Arrays.copyOf(captures, 2 * size);
            }
            counters[size] = counter;
            captures[size] = capture;
            size++;
        }

        void clear() {
            Arrays.fill(captures, 0, size, null);
            size = 0;
            generation++;
        }
    }

    /**
     * The whole pattern matched.
     */
    private record Match() implements Instruction {
    }

    /**
     * Go on at {@code to}.
     */
    private record Jump(int to) implements Instruction {
    }

    /**
     * Try {@code first}, then {@code second}.
     */
    private record Split(int first, int second) implements Instruction {
    }

    /**
     * Record the position in capture {@code slot}.
     */
    private record Save(int slot) implements Instruction {
    }

    /**
     * Go on only where the anchor holds.
     */
    private record Assert(Anchor kind) implements Instruction {
    }

    /**
     * Consume one character it {@link #accepts}.
     *
     * @param ranges  sorted, non-overlapping inclusive ranges of code points
     * @param negated whether the ranges are the characters not accepted
     */
    private record Consume(int[] ranges, boolean negated) implements Instruction {

        boolean accepts(final int character) {
            var low = 0;
            var high = ranges.length / 2 - 1;
            while (low <= high) {
                final var middle = (low + high) >>> 1;
                if (character < ranges[2 * middle]) {
                    high = middle - 1;
                } else if (character > ranges[2 * middle + 1]) {
                    low = middle + 1;
                } else {
                    return !negated;
                }
            }
            return negated;
        }
    }

    /**
     * Matches the empty text.
     */
    private record Empty() implements Node {
    }

    /**
     * One character in (or, negated, not in) the sorted ranges.
     */
    private record Set(int[] ranges, boolean negated) implements Node {
    }

    /**
     * A zero-width assertion.
     */
    private record Anchored(Anchor kind) implements Node {
    }

    /**
     * Capturing group {@code index}.
     */
    private record Group(Node body, int index) implements Node {
    }

    /**
     * The parts one after another.
     */
    private record Sequence(List<Node> parts) implements Node {
    }

    /**
     * One of the options, the first preferred.
     */
    private record Choice(List<Node> options) implements Node {
    }

    /**
     * The body repeated.
     *
     * @param most the most repetitions, -1 for no bound
     */
    private record Repeat(Node body, int least, int most, boolean greedy) implements Node {
    }

    /**
     * A bad pattern, caught by {@link #compile} and returned as an Err.
     */
    private static final class Failure extends RuntimeException {
        Failure(final String message) {
            super(message, null, false, false);
        }
    }

    /**
     * The pattern's syntax read into a {@link Node}, counting its capturing groups.
     */
    private static final class Parser {
        private final int[] pattern;
        private int at;
        private int groups;
        private boolean ignoreCase;
        private boolean dotAll;
        private boolean multiline;
        private boolean lazy;

        Parser(final int[] pattern, final boolean ignoreCase, final boolean dotAll) {
            this.pattern = pattern;
            this.ignoreCase = ignoreCase;
            this.dotAll = dotAll;
        }

        private static Failure fail(final String why) {
            return new Failure(why);
        }

        private static void append(final List<Integer> ranges, final int[] values) {
            for (final var value : values) {
                ranges.add(value);
            }
        }

        private boolean done() {
            return at >= pattern.length;
        }

        private int peek() {
            return pattern[at];
        }

        Node parse() {
            final var node = choice();
            if (!done()) {
                if (peek() == 0x29) {
                    throw fail("unexpected ): " + text());
                }
                throw fail("invalid regular expression: " + text());
            }
            return node;
        }

        private String text() {
            return text(0, pattern.length);
        }

        private String text(final int from, final int to) {
            return new String(pattern, from, to - from);
        }

        private Node choice() {
            final var options = new ArrayList<Node>();
            options.add(sequence());
            while (!done() && peek() == 0x7C) {
                at++;
                options.add(sequence());
            }
            return options.size() == 1 ? options.getFirst() : new Choice(List.copyOf(options));
        }

        private Node sequence() {
            final var parts = new ArrayList<Node>();
            while (!done() && peek() != 0x7C && peek() != 0x29) {
                final var atom = atom();
                if (atom == null) {
                    continue; // a flag group
                }
                parts.add(quantified(atom));
            }
            if (parts.isEmpty()) {
                return new Empty();
            }
            return parts.size() == 1 ? parts.getFirst() : new Sequence(List.copyOf(parts));
        }

        private Node quantified(final Node atom) {
            var node = atom;
            var repeated = false;
            while (!done()) {
                final var c = peek();
                final int least;
                final int most;
                if (c == 0x2A) {
                    least = 0;
                    most = -1;
                    at++;
                } else if (c == 0x2B) {
                    least = 1;
                    most = -1;
                    at++;
                } else if (c == 0x3F) {
                    least = 0;
                    most = 1;
                    at++;
                } else if (c == 0x7B) {
                    final var counted = counted();
                    if (counted == null) {
                        return node; // a literal {
                    }
                    least = counted[0];
                    most = counted[1];
                } else {
                    return node;
                }
                if (repeated) {
                    throw fail("bad repetition operator: " + text());
                }
                repeated = true;
                var greedy = !lazy;
                if (!done() && peek() == 0x3F) {
                    greedy = !greedy;
                    at++;
                }
                if (node instanceof Anchored || node instanceof Empty) {
                    throw fail("missing argument to repetition operator: " + text());
                }
                node = new Repeat(node, least, most, greedy);
            }
            return node;
        }

        /**
         * The digits at the cursor as a count, consumed; -1 when there are none, past {@link #MAX_REPEAT} capped.
         */
        private int number() {
            final var from = at;
            while (!done() && peek() >= 0x30 && peek() <= 0x39) {
                at++;
            }
            if (at == from) {
                return -1;
            }
            // A count of more than ten digits is past MAX_REPEAT however it reads.
            return at - from > 9 ? Integer.MAX_VALUE : Integer.parseInt(text(from, at));
        }

        /**
         * {@code {n}}, {@code {n,}} or {@code {n,m}} at the cursor, consumed, or null (and nothing consumed) when the
         * brace starts no count, which RE2 reads as literal.
         */
        private int[] counted() {
            final var start = at;
            at++;
            final var least = number();
            if (least < 0) {
                at = start;
                return null;
            }
            var most = least;
            if (!done() && peek() == 0x2C) {
                at++;
                most = number();
            }
            if (done() || peek() != 0x7D) {
                at = start;
                return null;
            }
            at++;
            if (least > MAX_REPEAT || most > MAX_REPEAT || (most >= 0 && most < least)) {
                throw fail("invalid repetition size: " + text(start, at));
            }
            return new int[]{least, most};
        }

        private Node atom() {
            final var c = pattern[at++];
            return switch (c) {
                case 0x28 -> group();
                case 0x5B -> characters();
                case 0x2E -> dotAll ? new Set(new int[]{0, 0x10FFFF}, false) : new Set(new int[]{0x0A, 0x0A}, true);
                case 0x5E -> new Anchored(multiline ? Anchor.LINE_START : Anchor.TEXT_START);
                case 0x24 -> new Anchored(multiline ? Anchor.LINE_END : Anchor.TEXT_END);
                case 0x5C -> escape();
                case 0x2A, 0x2B, 0x3F -> throw fail("missing argument to repetition operator: " + text());
                default -> literal(c);
            };
        }

        private Node literal(final int c) {
            final var ranges = new int[]{c, c};
            return new Set(ignoreCase ? folded(ranges) : ranges, false);
        }

        private Node group() {
            if (!done() && peek() == 0x3F) {
                at++;
                if (!done() && peek() == 0x50) {
                    // (?P<name>...)
                    at++;
                    if (done() || peek() != 0x3C) {
                        throw fail("invalid named capture group");
                    }
                    while (!done() && peek() != 0x3E) {
                        at++;
                    }
                    if (done()) {
                        throw fail("invalid named capture group");
                    }
                    at++;
                    return capture();
                }
                // Flags: (?flags) for the rest of the group, (?flags:...) for this one.
                final var saved = flags();
                var on = true;
                while (true) {
                    if (done()) {
                        throw fail("missing ): " + text());
                    }
                    final var flag = pattern[at++];
                    switch (flag) {
                        case 0x69 -> ignoreCase = on;
                        case 0x73 -> dotAll = on;
                        case 0x6D -> multiline = on;
                        case 0x55 -> lazy = on;
                        case 0x2D -> on = false;
                        case 0x29 -> {
                            return null; // flags for the rest
                        }
                        case 0x3A -> {
                            final var body = choice();
                            close();
                            restore(saved);
                            return body;
                        }
                        default -> throw fail("invalid or unsupported Perl syntax: " + text());
                    }
                }
            }
            return capture();
        }

        private Node capture() {
            final var index = ++groups;
            final var saved = flags();
            final var body = choice();
            close();
            restore(saved);
            return new Group(body, index);
        }

        private boolean[] flags() {
            return new boolean[]{ignoreCase, dotAll, multiline, lazy};
        }

        private void restore(final boolean[] flags) {
            ignoreCase = flags[0];
            dotAll = flags[1];
            multiline = flags[2];
            lazy = flags[3];
        }

        private void close() {
            if (done() || peek() != 0x29) {
                throw fail("missing ): " + text());
            }
            at++;
        }

        private Node escape() {
            if (done()) {
                throw fail("trailing \\");
            }
            final var c = pattern[at++];
            return switch (c) {
                case 0x64 -> new Set(DIGIT, false);
                case 0x44 -> new Set(DIGIT, true);
                case 0x77 -> new Set(WORD, false);
                case 0x57 -> new Set(WORD, true);
                case 0x73 -> new Set(SPACE, false);
                case 0x53 -> new Set(SPACE, true);
                case 0x62 -> new Anchored(Anchor.WORD);
                case 0x42 -> new Anchored(Anchor.NOT_WORD);
                case 0x41 -> new Anchored(Anchor.TEXT_START);
                case 0x7A -> new Anchored(Anchor.TEXT_END);
                default -> literal(escaped(c));
            };
        }

        /**
         * The character an escape that is not a class or an anchor stands for.
         */
        private int escaped(final int c) {
            switch (c) {
                case 0x6E :
                    return 0x0A;
                case 0x74 :
                    return 0x09;
                case 0x72 :
                    return 0x0D;
                case 0x66 :
                    return 0x0C;
                case 0x76 :
                    return 0x0B;
                case 0x61 :
                    return 0x07;
                case 0x78 :
                    return hex();
                default :
                    break;
            }
            // A digit (a backreference) and a letter with no meaning are errors; punctuation stands for itself.
            if (word(c)) {
                throw fail("invalid escape sequence: \\" + Character.toString(c));
            }
            return c;
        }

        /**
         * The code point the hex digits from {@code from} to {@code to} write. Only hex digits count, never a
         * sign or spaces.
         */
        private int digits(final int from, final int to) {
            final var text = text(from, to);
            var value = 0;
            for (var i = from; i < to; i++) {
                final var digit = Character.digit(pattern[i], 16);
                if (digit < 0 || pattern[i] > 0x7F) {
                    throw fail("invalid escape sequence: \\x" + text);
                }
                value = 16 * value + digit;
                if (value > 0x10FFFF) {
                    throw fail("invalid escape sequence: \\x" + text);
                }
            }
            if (from == to) {
                throw fail("invalid escape sequence: \\x" + text);
            }
            return value;
        }

        private int hex() {
            if (!done() && peek() == 0x7B) {
                final var from = ++at;
                while (!done() && peek() != 0x7D) {
                    at++;
                }
                if (done()) {
                    throw fail("invalid escape sequence: \\x{");
                }
                return digits(from, at++);
            }
            if (at + 2 > pattern.length) {
                throw fail("invalid escape sequence: \\x");
            }
            at += 2;
            return digits(at - 2, at);
        }

        private Node characters() {
            var negated = false;
            if (!done() && peek() == 0x5E) {
                negated = true;
                at++;
            }
            final var ranges = new ArrayList<Integer>();
            var first = true;
            while (true) {
                if (done()) {
                    throw fail("missing ]: " + text());
                }
                final var c = peek();
                if (c == 0x5D && !first) {
                    at++;
                    break;
                }
                first = false;
                if (c == 0x5B && at + 1 < pattern.length && pattern[at + 1] == 0x3A) {
                    append(ranges, named());
                    continue;
                }
                if (c == 0x5C) {
                    at++;
                    if (done()) {
                        throw fail("trailing \\");
                    }
                    final var e = pattern[at++];
                    final var set = switch (e) {
                        case 0x64 -> DIGIT;
                        case 0x77 -> WORD;
                        case 0x73 -> SPACE;
                        default -> null;
                    };
                    if (set != null) {
                        append(ranges, set);
                        continue;
                    }
                    if (e == 0x44 || e == 0x57 || e == 0x53) {
                        throw fail("negated class escapes in a class are not supported");
                    }
                    range(escaped(e), ranges);
                    continue;
                }
                at++;
                range(c, ranges);
            }
            final var normal = normal(ranges.stream().mapToInt(Integer::intValue).toArray());
            return new Set(ignoreCase ? folded(normal) : normal, negated);
        }

        /**
         * The range starting at {@code low}, {@code low-high} when a {@code -} and an end follow.
         */
        private void range(final int low, final List<Integer> ranges) {
            if (at + 1 < pattern.length && peek() == 0x2D && pattern[at + 1] != 0x5D) {
                at++;
                var high = pattern[at++];
                if (high == 0x5C) {
                    if (done()) {
                        throw fail("trailing \\");
                    }
                    high = escaped(pattern[at++]);
                }
                if (high < low) {
                    throw fail("invalid character class range");
                }
                ranges.add(low);
                ranges.add(high);
                return;
            }
            ranges.add(low);
            ranges.add(low);
        }

        /**
         * A {@code [:name:]} class at the cursor, consumed. Searched by code point, so a supplementary
         * character before the class does not shift it.
         */
        private int[] named() {
            var end = -1;
            for (var i = at + 2; i + 1 < pattern.length; i++) {
                if (pattern[i] == 0x3A && pattern[i + 1] == 0x5D) {
                    end = i;
                    break;
                }
            }
            if (end < 0) {
                throw fail("invalid character class: " + text());
            }
            final var name = text(at + 2, end);
            at = end + 2;
            return switch (name) {
                case "alpha" -> new int[]{0x41, 0x5A, 0x61, 0x7A};
                case "digit" -> DIGIT;
                case "alnum" -> new int[]{0x30, 0x39, 0x41, 0x5A, 0x61, 0x7A};
                case "upper" -> new int[]{0x41, 0x5A};
                case "lower" -> new int[]{0x61, 0x7A};
                case "space" -> SPACE;
                case "blank" -> new int[]{0x09, 0x09, 0x20, 0x20};
                case "punct" -> new int[]{0x21, 0x2F, 0x3A, 0x40, 0x5B, 0x60, 0x7B, 0x7E};
                case "xdigit" -> new int[]{0x30, 0x39, 0x41, 0x46, 0x61, 0x66};
                case "word" -> WORD;
                case "cntrl" -> new int[]{0x00, 0x1F, 0x7F, 0x7F};
                case "print" -> new int[]{0x20, 0x7E};
                case "graph" -> new int[]{0x21, 0x7E};
                default -> throw fail("invalid character class range: [:" + name + ":]");
            };
        }
    }

    /**
     * A parsed pattern compiled into the instructions the VM runs.
     */
    private static final class Compiler {
        private final List<Instruction> program = new ArrayList<>();

        /**
         * Whether {@code node} can match the empty text.
         */
        private static boolean nullable(final Node node) {
            return switch (node) {
                case Empty empty -> true;
                case Anchored anchored -> true;
                case Set set -> false;
                case Group group -> nullable(group.body());
                case Sequence sequence -> sequence.parts().stream().allMatch(Compiler::nullable);
                case Choice choice -> choice.options().stream().anyMatch(Compiler::nullable);
                case Repeat repeat -> repeat.least() == 0 || nullable(repeat.body());
            };
        }

        private void grow(final int by) {
            if (program.size() + by > MAX_PROGRAM) {
                throw new Failure("pattern too large: compile failed");
            }
        }

        void emit(final Node node) {
            grow(1);
            switch (node) {
                case Empty empty -> {
                }
                case Set set -> program.add(new Consume(set.ranges(), set.negated()));
                case Anchored anchored -> program.add(new Assert(anchored.kind()));
                case Group group -> {
                    program.add(new Save(2 * group.index()));
                    emit(group.body());
                    program.add(new Save(2 * group.index() + 1));
                }
                case Sequence sequence -> {
                    for (final var part : sequence.parts()) {
                        emit(part);
                    }
                }
                case Choice choice -> choose(choice.options());
                case Repeat repeat -> repeat(repeat);
            }
        }

        /**
         * split L1, next; L1: a; jmp end; next: split L2, ...; last: z.
         */
        private void choose(final List<Node> options) {
            final var jumps = new ArrayList<Integer>();
            for (var i = 0; i < options.size(); i++) {
                if (i < options.size() - 1) {
                    final var split = program.size();
                    program.add(new Split(split + 1, -1));
                    emit(options.get(i));
                    jumps.add(program.size());
                    program.add(new Jump(-1));
                    program.set(split, new Split(split + 1, program.size()));
                } else {
                    emit(options.get(i));
                }
            }
            for (final var jump : jumps) {
                program.set(jump, new Jump(program.size()));
            }
        }

        private void repeat(final Repeat repeat) {
            final var body = repeat.body();
            final var greedy = repeat.greedy();
            if (repeat.most() < 0) {
                // x{n,} is x{n-1} then x+. x* is a loop, or x+ made optional when x can match empty: RE2's forms,
                // which keep the priorities right.
                for (var i = 1; i < repeat.least(); i++) {
                    emit(body);
                }
                if (repeat.least() > 0) {
                    plus(body, greedy);
                } else if (nullable(body)) {
                    final var skip = program.size();
                    program.add(new Split(-1, -1));
                    plus(body, greedy);
                    order(skip, skip + 1, program.size(), greedy);
                } else {
                    // L: split body, end; body; jmp L
                    final var top = program.size();
                    program.add(new Split(-1, -1));
                    emit(body);
                    program.add(new Jump(top));
                    order(top, top + 1, program.size(), greedy);
                }
            } else {
                for (var i = 0; i < repeat.least(); i++) {
                    emit(body);
                }
                // Each optional copy, when skipped, skips the rest too: x{1,3} is x(x(x)?)?.
                final var splits = new ArrayList<Integer>();
                for (var i = repeat.least(); i < repeat.most(); i++) {
                    splits.add(program.size());
                    program.add(new Split(-1, -1));
                    emit(body);
                }
                for (final var split : splits) {
                    order(split, split + 1, program.size(), greedy);
                }
            }
        }

        /**
         * {@code x+}: {@code body}, then back to it again or on.
         */
        private void plus(final Node body, final boolean greedy) {
            final var top = program.size();
            emit(body);
            grow(1);
            final var split = program.size();
            program.add(new Split(-1, -1));
            order(split, top, program.size(), greedy);
        }

        /**
         * The split at {@code at} tries {@code body} first when {@code greedy}, else {@code end}.
         */
        private void order(final int at, final int body, final int end, final boolean greedy) {
            program.set(at, greedy ? new Split(body, end) : new Split(end, body));
        }
    }
}
