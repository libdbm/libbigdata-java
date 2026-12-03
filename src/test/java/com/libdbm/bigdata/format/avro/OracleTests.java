package com.libdbm.bigdata.format.avro;

import com.libdbm.bigdata.core.Conversions;
import com.libdbm.bigdata.core.Decimal;
import com.libdbm.bigdata.core.ErrorDetails;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.util.JSON;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Every {@code .avro} fixture (the fastavro files, the hostile files and the Iceberg manifests written by Spark and
 * pyiceberg) read by {@link AvroReader}, over bytes and through storage, against what a reference reader reads from
 * the same files ({@code records.tsv}, written by a reference script): the record count and each record, or the
 * failure's kind and message. This library's values are written in the reference script's form in one place,
 * {@link #text(Object)}, and the reference exception classes are translated to kinds in another,
 * {@link #reference(String)}.
 */
class OracleTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final AvroReader READER = new AvroReader(AvroOptions.defaults());

    /**
     * The {@code records.tsv} lines of each file and mode ({@code name\tmode}), without that prefix.
     */
    private static final Map<String, List<String>> ORACLE = oracle();

    /**
     * The directory of the Avro fixtures.
     */
    static Path root() {
        try {
            return Path.of(Objects.requireNonNull(OracleTests.class.getResource("records.tsv")).toURI()).getParent();
        } catch (final URISyntaxException error) {
            throw new IllegalStateException(error);
        }
    }

    /**
     * The bytes of the fixture {@code name}, relative to {@link #root()}.
     */
    static byte[] bytes(final String name) {
        try {
            return Files.readAllBytes(root().resolve(name));
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static Map<String, List<String>> oracle() {
        try {
            final var out = new LinkedHashMap<String, List<String>>();
            for (final var line : Files.readAllLines(root().resolve("records.tsv"), StandardCharsets.UTF_8)) {
                final var parts = line.split("\t", 3);
                out.computeIfAbsent(parts[0] + "\t" + parts[1], key -> new ArrayList<>()).add(reference(parts[2]));
            }
            return out;
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * Every {@code .avro} file under the fixtures, relative to {@link #root()}.
     */
    static Stream<String> names() {
        final var root = root();
        try (var files = Files.walk(root)) {
            return files.filter(path -> path.toString().endsWith(".avro"))
                    .map(path -> root.relativize(path).toString().replace('\\', '/')).sorted().toList().stream();
        } catch (final IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    /**
     * A {@code records.tsv} line in this library's form: a failure's reference exception class becomes its kind. A
     * {@code FormatException} is CORRUPT, a materialization cap's {@code StateError} LIMIT, an
     * {@code UnsupportedError} UNSUPPORTED and an {@code ArgumentError} INVALID. A schema message names a JSON value's
     * type as JSON does ({@code null} for the reference {@code Null}), and a date out of range as outside the
     * supported range.
     */
    private static String reference(final String line) {
        if (!line.startsWith("ERR\t")) {
            return line;
        }
        final var parts = line.split("\t", 3);
        final var kind = switch (parts[1]) {
            case "FormatException" -> "CORRUPT";
            case "StateError" -> parts[2].contains("exceeds max") ? "LIMIT" : "STATE";
            case "UnsupportedError" -> "UNSUPPORTED";
            case "ArgumentError" -> "INVALID";
            default -> "?" + parts[1];
        };
        final var message = parts[2].replace("Avro schema: unexpected Null", "Avro schema: unexpected null")
                .replace("outside the range of a DateTime", "outside the supported date range");
        return "ERR\t" + kind + "\t" + message;
    }

    /**
     * {@code value} as the reference script that wrote {@code records.tsv} writes a decoded value: an
     * {@code Integer} as an {@code int}, a {@code Float} widened to a {@code double}, a {@code Decimal} as its
     * unscaled {@code BigInt}, an {@code Instant} as a {@code DateTime}'s microseconds, a {@code Duration} as a
     * {@code Duration}, a {@code byte[]} as a {@code Uint8List}.
     */
    static String text(final Object value) {
        return switch (value) {
            case null -> "null";
            case Boolean flag -> flag.toString();
            case Integer number -> number.toString();
            case Long number -> number.toString();
            // The reference script's getUint64 is a signed int, so its hex carries a sign.
            case Float number -> "d" + Long.toString(Double.doubleToRawLongBits(number), 16);
            case Double number -> "d" + Long.toString(Double.doubleToRawLongBits(number), 16);
            case String string -> JSON.write(string);
            case Decimal number -> "n" + number.unscaled();
            case BigInteger number -> "n" + number;
            case Instant at -> "t" + Conversions.micros(at);
            case Duration at -> "u" + Conversions.micros(at);
            case byte[] bytes -> "x" + HexFormat.of().formatHex(bytes);
            case List<?> list -> "[" + list.stream().map(OracleTests::text).collect(Collectors.joining(",")) + "]";
            case Map<?, ?> map -> "{" + map.entrySet().stream()
                    .map(entry -> text(entry.getKey()) + ":" + text(entry.getValue()))
                    .collect(Collectors.joining(",")) + "}";
            default -> "?" + value.getClass().getSimpleName();
        };
    }

    /**
     * {@code result} in the script's lines.
     */
    private static List<String> lines(final Result<List<Map<String, Object>>, ErrorDetails> result) {
        if (!result.ok()) {
            final var error = result.error();
            return List.of("ERR\t" + error.kind().name() + "\t" + error.message().replace("\t", " ")
                    .replace("\n", " "));
        }
        final var records = result.value();
        final var out = new ArrayList<String>();
        out.add("OK\t" + records.size());
        for (var index = 0; index < records.size(); index++) {
            out.add(index + "\t" + text(records.get(index)));
        }
        return out;
    }

    @Test
    void testEveryFixtureHasAnOracle() {
        assertEquals(names().toList(), ORACLE.keySet().stream().map(key -> key.split("\t")[0]).distinct().sorted()
                .toList());
    }

    @ParameterizedTest
    @MethodSource("names")
    void testFixtureReads(final String name) {
        assertEquals(ORACLE.get(name + "\tbytes"), lines(READER.read(bytes(name))), "bytes");
        assertEquals(ORACLE.get(name + "\tstorage"), lines(READER.read(LOCAL,
                Location.file(root().resolve(name).toString()))), "storage");
    }
}
