package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.core.internal.Limits;
import com.libdbm.bigdata.core.internal.Malformed;
import com.libdbm.bigdata.format.parquet.internal.reader.Footer;
import com.libdbm.bigdata.format.parquet.internal.schema.Converter;
import com.libdbm.bigdata.format.parquet.internal.schema.Layout;
import com.libdbm.bigdata.format.parquet.internal.schema.Tree;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnChunk;
import com.libdbm.bigdata.format.parquet.internal.thrift.ColumnMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompactWriter;
import com.libdbm.bigdata.format.parquet.internal.thrift.CompressionCodec;
import com.libdbm.bigdata.format.parquet.internal.thrift.FileMetaData;
import com.libdbm.bigdata.format.parquet.internal.thrift.ParquetType;
import com.libdbm.bigdata.format.parquet.internal.thrift.Repetition;
import com.libdbm.bigdata.format.parquet.internal.thrift.RowGroup;
import com.libdbm.bigdata.format.parquet.internal.thrift.SchemaElement;
import com.libdbm.bigdata.format.parquet.internal.thrift.Struct;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Entry;
import com.libdbm.bigdata.storage.Fault;
import com.libdbm.bigdata.storage.Input;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Output;
import com.libdbm.bigdata.storage.Storage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reading and checking the footer: the schema limits and footer checks, the magic and footer length, the
 * {@code Input} closed on every path, and every copied fixture's footer and columns against the reference
 * ({@code footers.tsv}, made by a reference metadata reader and schema converter over the same files). The
 * schema-limit tests read through {@link Footer}, where the checks are.
 */
class FooterTests {

    private static final Location FILE = ok(Location.parse("mem://test/crafted.parquet"));

    private MemoryStorage storage;

    /**
     * {@code PAR1}, the footer, its length and {@code PAR1}, with {@code prefix} bytes before the footer.
     */
    private static byte[] file(final byte[] footer, final int prefix) {
        final var bytes = new byte[4 + prefix + footer.length + 8];
        System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, bytes, 0, 4);
        System.arraycopy(footer, 0, bytes, 4 + prefix, footer.length);
        final var at = 4 + prefix + footer.length;
        for (var i = 0; i < 4; i++) {
            bytes[at + i] = (byte) (footer.length >>> (8 * i));
        }
        System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, bytes, at + 4, 4);
        return bytes;
    }

    private static byte[] serialize(final FileMetaData metadata) {
        final var writer = new CompactWriter();
        metadata.write(writer);
        return writer.bytes();
    }

    private static SchemaElement group(final String name, final int children) {
        return SchemaElement.builder().name(name).children(children).repetition(Repetition.OPTIONAL).build();
    }

    private static SchemaElement leaf(final String name) {
        return SchemaElement.builder().name(name).type(ParquetType.INT32).repetition(Repetition.REQUIRED).build();
    }

    @BeforeEach
    void setup() {
        storage = new MemoryStorage();
    }

    /**
     * Replaces the crafted file: a publish does not overwrite.
     */
    private void put(final byte[] bytes) {
        storage.delete(FILE);
        ok(storage.publish(FILE, bytes));
    }

    /**
     * The footer of a file with {@code schema}, no row groups and no rows.
     */
    private void craft(final List<SchemaElement> schema) {
        put(file(serialize(new FileMetaData(1, schema, 0, List.of(), null, null, null)), 0));
    }

    /**
     * The footer and columns, as {@code ParquetReader.schema} reads them.
     */
    private Result<?, ErrorDetails> schema() {
        final var footer = Footer.read(storage, FILE);
        return footer.ok() ? Malformed.capture(() -> Converter.leaves(footer.value().schema())) : footer;
    }

    @Test
    void testTheCraftedFileIsReadBack() {
        put(file(serialize(new FileMetaData(2, List.of(group("root", 1), leaf("x")), 0, List.of(), null, "me",
                null)), 0));
        final var footer = ok(Footer.read(storage, FILE));
        assertEquals("me", footer.creator());
        assertTrue(footer.groups().isEmpty());
    }

    /**
     * A storage that counts the inputs it opens and closes.
     */
    static final class Watched implements Storage {

        final AtomicInteger opened = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();
        private final Storage inner;

        Watched(final Storage inner) {
            this.inner = inner;
        }

        @Override
        public String scheme() {
            return inner.scheme();
        }

        @Override
        public Result<Input, ErrorDetails> open(final Location location) {
            return inner.open(location).map(input -> {
                opened.incrementAndGet();
                return new Input() {
                    @Override
                    public long length() {
                        return input.length();
                    }

                    @Override
                    public Result<byte[], ErrorDetails> read(final long offset, final int count) {
                        return input.read(offset, count);
                    }

                    @Override
                    public Stream<Result<byte[], ErrorDetails>> stream(final long offset) {
                        return input.stream(offset);
                    }

                    @Override
                    public void close() {
                        closed.incrementAndGet();
                        input.close();
                    }
                };
            });
        }

        @Override
        public Result<Output, ErrorDetails> create(final Location location) {
            return inner.create(location);
        }

        @Override
        public Result<Void, ErrorDetails> publish(final Location location, final byte[] bytes) {
            return inner.publish(location, bytes);
        }

        @Override
        public Stream<Result<Entry, ErrorDetails>> list(final Location prefix, final boolean recursive) {
            return inner.list(prefix, recursive);
        }

        @Override
        public Result<Optional<Entry>, ErrorDetails> stat(final Location location) {
            return inner.stat(location);
        }

        @Override
        public Result<Void, ErrorDetails> delete(final Location location) {
            return inner.delete(location);
        }

        @Override
        public Result<Location, ErrorDetails> confine(final Location root, final Location location) {
            return inner.confine(root, location);
        }
    }

    @Nested
    class ParquetSchemaLimits {

        @Test
        void testASchemaNestedPastTheDepthLimitThrows() {
            final var schema = new ArrayList<SchemaElement>();
            schema.add(group("root", 1));
            for (var i = 0; i < 50000; i++) {
                schema.add(group("g" + i, 1));
            }
            schema.add(leaf("x"));
            craft(schema);
            failsWith(schema(), Kind.CORRUPT, "Parquet schema nesting exceeds depth 100");
        }

        @Test
        void testASchemaWiderThanTheFieldLimitThrows() {
            final var schema = new ArrayList<SchemaElement>();
            schema.add(group("root", Limits.FIELDS + 1));
            for (var i = 0; i <= Limits.FIELDS; i++) {
                schema.add(leaf("c" + i));
            }
            craft(schema);
            failsWith(schema(), Kind.CORRUPT, "Parquet schema has 1048578 elements (limit 1048576)");
        }

        @Test
        void testAChildCountRunningPastTheListThrows() {
            craft(List.of(group("root", 3), leaf("a")));
            failsWith(schema(), Kind.CORRUPT, "Parquet schema declares more children than it lists");
        }

        @Test
        void testAModestNestedSchemaStillReads() {
            final var schema = new ArrayList<SchemaElement>();
            schema.add(group("root", 1));
            for (var i = 0; i < 20; i++) {
                schema.add(group("g" + i, 1));
            }
            schema.add(leaf("x"));
            craft(schema);
            ok(schema());
        }
    }

    @Nested
    class FooterGuard {

        // A footer whose offsets or sizes fall outside a 100-byte file fails at validation, rather than driving a
        // read outside the file or a huge allocation.
        private static FileMetaData meta(final long offset, final long size) {
            final var root = SchemaElement.builder().children(1).build();
            final var leaf = SchemaElement.builder().name("c").type(ParquetType.INT32).build();
            final var column = new ColumnMetaData(ParquetType.INT32, List.of(), List.of("c"),
                    CompressionCodec.UNCOMPRESSED, 1, 0, size, null, offset, null, null, null, null, null, null);
            final var chunk = new ColumnChunk(null, 0, column, null, null, null, null, null);
            final var group = new RowGroup(List.of(chunk), 0, 1, null, null, null, null);
            return new FileMetaData(1, List.of(root, leaf), 1, List.of(group), null, null, null);
        }

        private static Result<?, ErrorDetails> validate(final FileMetaData metadata) {
            return Malformed.capture(() -> {
                Footer.validate(metadata, 100);
                return metadata;
            });
        }

        @Test
        void testADataPageOffsetPastTheFileLengthIsRejected() {
            failsWith(validate(meta(1 << 30, 10)), Kind.CORRUPT,
                    "Parquet column \"c\": data page offset 1073741824 outside file (length 100)");
        }

        @Test
        void testAChunkSizeThatRunsPastEOFIsRejected() {
            failsWith(validate(meta(50, 1 << 30)), Kind.CORRUPT,
                    "Parquet column chunk (offset 50 + size 1073741824) exceeds file length 100");
        }

        @Test
        void testAnInBoundsChunkPassesValidation() {
            // offset 10 + size 20 = 30 <= 100.
            ok(validate(meta(10, 20)));
        }

        @Test
        void testASizeThatWouldOverflowIsRejected() {
            failsWith(validate(meta(50, Long.MAX_VALUE - 10)), Kind.CORRUPT, "exceeds file length 100");
        }
    }

    /**
     * Hostile footers: a footer of empty row-group structs.
     */
    @Nested
    class Hostile {

        /**
         * A footer whose {@code row_groups} holds {@code size} one-byte empty structs.
         */
        private byte[] footer(final int size) {
            final var varint = new ArrayList<Byte>();
            for (var value = size;; value >>>= 7) {
                if ((value & ~0x7F) == 0) {
                    varint.add((byte) value);
                    break;
                }
                varint.add((byte) (value & 0x7F | 0x80));
            }
            // Field 4 (row_groups), a list of more than 14 structs, then each element a struct STOP.
            final var bytes = new byte[2 + varint.size() + size + 1];
            bytes[0] = 0x49;
            bytes[1] = (byte) 0xFC;
            for (var i = 0; i < varint.size(); i++) {
                bytes[2 + i] = varint.get(i);
            }
            return file(bytes, 0);
        }

        private void fails(final int size) {
            put(footer(size));
            failsWith(new ParquetReader(ParquetOptions.defaults()).read(storage, FILE, ScanOptions.defaults()),
                    Kind.CORRUPT, "Parquet row group lacks a required field (columns, total_byte_size, num_rows)");
        }

        @Test
        @Timeout(30)
        void testFooter16() {
            fails(16 << 20);
        }

        @Test
        @Timeout(30)
        void testFooter100() {
            fails(100 << 20);
        }

        /**
         * Every row group holds one chunk per leaf column.
         */
        @Test
        void testARowGroupWithTooFewOrTooManyChunksIsCorrupt() {
            final var root = SchemaElement.builder().children(2).build();
            final var column = new ColumnMetaData(ParquetType.INT32, List.of(), List.of("a"),
                    CompressionCodec.UNCOMPRESSED, 1, 0, 1, null, 4, null, null, null, null, null, null);
            final var chunk = new ColumnChunk(null, 0, column, null, null, null, null, null);
            for (final var chunks : List.of(List.of(chunk), List.of(chunk, chunk, chunk))) {
                final var group = new RowGroup(chunks, 0, 1, null, null, null, null);
                final var metadata = new FileMetaData(1, List.of(root, leaf("a"), leaf("b")), 1, List.of(group),
                        null, null, null);
                failsWith(Malformed.capture(() -> {
                    Footer.validate(metadata, 100);
                    return metadata;
                }), Kind.CORRUPT, "Parquet row group has " + chunks.size() + " column chunks for 2 columns");
            }
        }
    }

    @Nested
    class Reading {

        private static final List<SchemaElement> FLAT = List.of(group("root", 1), leaf("x"));

        @Test
        void testAFileTooShortOrWithoutMagicIsCorrupt() {
            put(new byte[]{'P', 'A', 'R', '1'});
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "missing or incorrect magic bytes");
            final var bytes = file(serialize(new FileMetaData(1, FLAT, 0, List.of(), null, null, null)), 0);
            bytes[bytes.length - 1] = 'X';
            put(bytes);
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "missing or incorrect magic bytes");
        }

        @Test
        void testAFooterLengthOutsideTheFileIsCorrupt() {
            final var bytes = file(serialize(new FileMetaData(1, FLAT, 0, List.of(), null, null, null)), 0);
            bytes[bytes.length - 8] = (byte) (bytes.length - 7);
            put(bytes);
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "Invalid footer length: " + (bytes.length - 7));
            for (var i = 0; i < 4; i++) {
                bytes[bytes.length - 8 + i] = 0;
            }
            put(bytes);
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "Invalid footer length: 0");
        }

        @Test
        void testAFooterOverTheCapIsCorrupt() {
            final var bytes = new byte[12];
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, bytes, 0, 4);
            System.arraycopy("PAR1".getBytes(StandardCharsets.US_ASCII), 0, bytes, 8, 4);
            final var size = (int) Limits.FOOTER + 1;
            for (var i = 0; i < 4; i++) {
                bytes[4 + i] = (byte) (size >>> (8 * i));
            }
            put(bytes);
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "Invalid footer length: " + size);
        }

        @Test
        void testTheVersionAndRowsAreChecked() {
            put(file(serialize(new FileMetaData(3, FLAT, 0, List.of(), null, null, null)), 0));
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "Unsupported Parquet version: 3");
            put(file(serialize(new FileMetaData(2, FLAT, 5, List.of(), null, null, null)), 0));
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "No row groups but numRows is 5");
            put(file(serialize(new FileMetaData(2, List.of(), 0, List.of(), null, null, null)), 0));
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "Empty schema in metadata");
            put(file(serialize(new FileMetaData(2, List.of(leaf("x")), 0, List.of(), null, null, null)), 0));
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "Invalid root schema element");
        }

        @Test
        void testAFooterWithoutARequiredFieldIsCorrupt() {
            // Each of version, schema, num_rows and row_groups left out in turn: once read as 0 or empty, so a
            // corrupt footer could read as an empty file.
            for (var missing = 1; missing <= 4; missing++) {
                final var field = missing;
                final Struct footer = writer -> {
                    if (field != 1) {
                        writer.i32(1, 1);
                    }
                    if (field != 2) {
                        writer.structs(2, FLAT);
                    }
                    if (field != 3) {
                        writer.i64(3, 0L);
                    }
                    if (field != 4) {
                        writer.structs(4, List.of());
                    }
                };
                final var writer = new CompactWriter();
                footer.write(writer);
                put(file(writer.bytes(), 0));
                // The message names the field left out.
                failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "Parquet footer lacks a required field ("
                        + List.of("version", "schema", "num_rows", "row_groups").get(field - 1) + ")");
            }
            put(file(serialize(new FileMetaData(1, FLAT, 0, List.of(), null, null, null)), 0));
            ok(Footer.read(storage, FILE));
        }

        @Test
        void testAnElementOutsideTheTreeOrWithNegativeChildrenIsCorrupt() {
            craft(List.of(group("root", 1), leaf("a"), leaf("b")));
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "Parquet schema element 2 is outside the tree");
            craft(List.of(group("root", 1), group("g", -1)));
            failsWith(Footer.read(storage, FILE), Kind.CORRUPT, "Parquet schema element 1 has -1 children");
        }

        @Test
        void testAMissingFileIsMissing() {
            failsWith(Footer.read(storage, ok(Location.parse("mem://test/none.parquet"))), Kind.MISSING);
        }

        @Test
        void testTheInputIsClosedOnEveryPath() {
            final var watched = new Watched(storage);
            put(file(serialize(new FileMetaData(1, FLAT, 0, List.of(), null, null, null)), 3));
            ok(Footer.read(watched, FILE));
            put(new byte[]{1, 2, 3});
            failsWith(Footer.read(watched, FILE), Kind.CORRUPT);
            put(file(new byte[]{(byte) 0xFF, 1, 2}, 0));
            failsWith(Footer.read(watched, FILE), Kind.CORRUPT);
            assertEquals(3, watched.opened.get());
            assertEquals(3, watched.closed.get());

            final Fault fault = (operation, location) -> operation == Fault.Operation.READ
                    ? Optional.of(new Fault.Injection(new ErrorDetails(Kind.IO, "read failed"), false))
                    : Optional.empty();
            final var failing = new MemoryStorage(fault);
            ok(failing.publish(FILE, file(serialize(new FileMetaData(1, FLAT, 0, List.of(), null, null, null)), 0)));
            final var broken = new Watched(failing);
            failsWith(Footer.read(broken, FILE), Kind.IO, "read failed");
            assertEquals(1, broken.closed.get());
        }
    }

    @Nested
    class Fixtures {

        /**
         * The reference line of DuckDB's INTERVAL column, which reads as an interval here.
         */
        private static final String INTERVAL = "duckdb_interval.parquet\tfield\td\tbinary\ttrue\tnull\tnull\tnull";

        private static Path root() {
            try {
                return Path.of(Objects.requireNonNull(FooterTests.class.getResource("footers.tsv")).toURI())
                        .getParent();
            } catch (final URISyntaxException error) {
                throw new IllegalStateException(error);
            }
        }

        /**
         * The reference footer and columns of each fixture, by its path under the fixtures.
         */
        private static Map<String, List<String[]>> expected() {
            final var lines = new LinkedHashMap<String, List<String[]>>();
            try (var stream = Files.lines(root().resolve("footers.tsv"), StandardCharsets.UTF_8)) {
                stream.map(line -> line.split("\t", -1))
                        .forEach(parts -> lines.computeIfAbsent(parts[0], name -> new ArrayList<>()).add(parts));
            } catch (final IOException error) {
                throw new UncheckedIOException(error);
            }
            return lines;
        }

        @Test
        void testEveryFixtureIsExpected() throws IOException {
            final var root = root();
            try (Stream<Path> files = Files.walk(root)) {
                // The files under written/ are the reference writer's, for the reader's tests.
                final var names = files.filter(path -> path.toString().endsWith(".parquet"))
                        .map(path -> root.relativize(path).toString().replace('\\', '/'))
                        .filter(name -> !name.startsWith("written/")).sorted().toList();
                assertEquals(97, names.size());
                assertEquals(names, expected().keySet().stream().sorted().toList());
            }
        }

        @Test
        void testEveryFixtureFooterAndSchemaRead() {
            final var local = new LocalStorage();
            final var differences = new ArrayList<String>();
            for (final var entry : expected().entrySet()) {
                final var name = entry.getKey();
                final var lines = entry.getValue();
                final var head = lines.getFirst();
                final var read = Footer.read(local, Location.file(root().resolve(name).toString()));
                // ERR is the reference FormatException, CORRUPT; UNSUPPORTED is its own kind.
                if (head[1].equals("ERR") || head[1].equals("UNSUPPORTED")) {
                    final var kind = head[1].equals("ERR") ? Kind.CORRUPT : Kind.UNSUPPORTED;
                    if (read.ok() || read.error().kind() != kind || !read.error().message().equals(head[2])) {
                        differences.add(name + ": expected " + kind + " " + head[2] + ", got " + read);
                    }
                    continue;
                }
                if (!read.ok()) {
                    differences.add(name + ": " + read.error());
                    continue;
                }
                final var footer = read.value();
                final var actual = new ArrayList<String>();
                actual.add(String.join("\t", name, "OK", String.valueOf(footer.version()),
                        String.valueOf(footer.rows()), String.valueOf(footer.groups().size()),
                        String.valueOf(Layout.of(footer.schema()).paths().size())));
                for (final var leaf : Converter.leaves(footer.schema())) {
                    actual.add(String.join("\t", name, "field", Tree.name(leaf.name()), leaf.type().label(),
                            String.valueOf(leaf.nullable()), String.valueOf(leaf.precision()),
                            String.valueOf(leaf.scale()), String.valueOf(leaf.id())));
                }
                // Parquet's 12-byte INTERVAL reads as an interval, where the reference line says binary.
                final var wanted = lines.stream().map(parts -> String.join("\t", parts)).map(line -> line
                        .equals(INTERVAL) ? line.replace("\tbinary\t", "\tinterval\t") : line).toList();
                if (!wanted.equals(actual)) {
                    differences.add(name + ": expected " + wanted + ", got " + actual);
                }
            }
            assertEquals(List.of(), differences);
        }
    }
}
