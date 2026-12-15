package com.libdbm.bigdata.format.parquet;

import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.LocalStorage;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static com.libdbm.bigdata.sql.Results.failsWith;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Dictionary-encoded text pages are kept as indices over the chunk's dictionary, their
 * bytes copied only when a batch is built. The fixture's chunk starts dictionary-encoded and falls
 * back to PLAIN pages (pyarrow with a 4 KiB dictionary limit), with a NULL every seventh row, so one batch can mix rows
 * of both kinds. The hostile {@code dict_bomb.parquet}, a long run over a large entry, is read in
 * {@link HostileTests}.
 */
class DictionaryTests {

    private static final LocalStorage LOCAL = new LocalStorage();

    private static final Location FILE = Chunks.fixture("dictionary_fallback.parquet");

    private static final List<String> TEXTS = List.of("ä", "bb", "ccc", "日本");

    private static List<Object> expected() {
        final var out = new ArrayList<Object>();
        for (var i = 0; i < 5000; i++) {
            out.add(i % 7 == 3 ? null : i < 2000 ? TEXTS.get(i % 4) : "v" + String.format("%05d", i));
        }
        return out;
    }

    @Test
    void testAWholeReadGivesEveryValue() {
        final var table = ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, FILE, ScanOptions.defaults()));
        assertEquals(expected(), table.column("s").value().orElseThrow().values());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 7, 1000, 1999, 2001, 4096})
    void testBatchesOfSizeGiveEveryValueInOrder(final int size) {
        final var values = new ArrayList<Object>();
        try (var batches = new ParquetReader(ParquetOptions.defaults()).batches(LOCAL, FILE, size,
                ScanOptions.defaults())) {
            batches.forEach(batch -> values.addAll(ok(batch).column("s").value().orElseThrow().values()));
        }
        assertEquals(expected(), values);
    }

    /**
     * A binary dictionary, with no UTF8 annotation, decodes each entry to an array of its own, so it is charged as it
     * will be held: 10,000 four-byte entries are an 80 KB page but 280 KB decoded, past a 200 KB page cap. This
     * library's writer never dictionary-encodes binary, so the fixture is pyarrow's: a column {@code b} of the
     * 10,000 values {@code i.to_bytes(4, "big")}, written with {@code use_dictionary=True, compression="NONE"}.
     */
    @Test
    void testABinaryDictionaryIsChargedAsItWillBeHeld() {
        final var file = Location.file(Chunks.root().getParent().resolve("hostile").resolve("binary_dictionary.parquet")
                .toString());
        final var capped = new ParquetReader(ParquetOptions.builder().page(200_000).build());
        failsWith(capped.read(LOCAL, file, ScanOptions.defaults()), Kind.LIMIT,
                "Parquet dictionary of 10000 entries exceeds maxPageBytes=200000 once decoded; raise "
                        + "ParquetOptions.page");
        assertEquals(10_000, ok(new ParquetReader(ParquetOptions.defaults()).read(LOCAL, file,
                ScanOptions.defaults())).size());
    }
}
