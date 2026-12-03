package com.libdbm.bigdata.format.dataset;

import com.libdbm.bigdata.core.Column;
import com.libdbm.bigdata.core.DataType;
import com.libdbm.bigdata.core.Field;
import com.libdbm.bigdata.core.IntegerColumn;
import com.libdbm.bigdata.core.Schema;
import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.core.internal.Counters;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.scan.ScanOptions;
import com.libdbm.bigdata.storage.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;

import static com.libdbm.bigdata.format.dataset.DiscoveryTests.LOCAL;
import static com.libdbm.bigdata.format.dataset.DiscoveryTests.values;
import static com.libdbm.bigdata.sql.Results.ok;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Eager limits and the join: an eager read with a limit stops reading files' rows once the limit is met (every
 * file's footer is still read for the schema), and the join releases each file's columns as they are joined, so it
 * holds about one copy of the rows the caps count.
 */
@Timeout(120)
class LimitTests {

    /**
     * {@code limit(1)} over 12 one-row files reads the column chunks of 1 file under the caps (serial) and of at
     * most {@code concurrency} with both caps off; every file is opened for its footer, as the schema is the full
     * listing's.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testAnEagerLimitStopsReadingRowsOnceItIsMet(final int concurrency) {
        final var storage = StreamingTests.watched(false);
        final var capped = concurrency == 1;
        final var scan = capped ? ScanOptions.builder().limit(1).build()
                : ScanOptions.builder().maxRows(null).maxBytes(null).limit(1).build();
        final var counters = new Counters();
        final var table = counters.measure(() -> ok(new DatasetReader(DatasetOptions.builder()
                .concurrency(concurrency).build()).read(storage, StreamingTests.ROOT, scan)));
        assertEquals(List.of(0L), values(table, "id"));
        assertEquals(List.of("id", "v"), table.schema().names());
        // Each file holds two column chunks, id and v.
        assertTrue(counters.columns.get() <= 2L * concurrency, counters.columns + " column chunks read");
        assertEquals(StreamingTests.FILES, counters.footers.get());
    }

    /**
     * Four files of 24 MB of rows (96 MB, two columns of 1,500,000 rows each) read eagerly in a child of 168 MB: a
     * join that held every file's table while it built the joined one would run out of memory under 176 MB; one that
     * releases each file's columns as their field is joined peaks at the rows and one joined column, and finishes
     * under 160 MB.
     */
    @Test
    void testTheJoinReleasesEachFilesColumnsAsTheyAreJoined(@TempDir final Path directory) {
        final var rows = 1_500_000;
        final var columns = new ArrayList<Column>();
        final var fields = new ArrayList<Field>();
        for (final var name : List.of("a", "b")) {
            columns.add(ok(IntegerColumn.of(name, DataType.INT64, LongStream.range(0, rows).boxed().toList(),
                    false)));
            fields.add(Field.of(name, DataType.INT64, false));
        }
        final var table = ok(Table.of("t", columns, new Schema(fields)));
        final var writer = new ParquetWriter(ParquetOptions.defaults());
        for (var i = 0; i < 4; i++) {
            ok(writer.write(LOCAL, Location.file(directory.resolve("f" + i + ".parquet").toString()), table));
        }
        assertEquals("ok " + 4 * rows, Joined.read("-Xmx168m", directory));
    }
}
