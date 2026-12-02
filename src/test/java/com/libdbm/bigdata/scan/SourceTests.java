package com.libdbm.bigdata.scan;

import org.junit.jupiter.api.Test;
import com.libdbm.bigdata.format.arrow.ArrowOptions;
import com.libdbm.bigdata.format.avro.AvroOptions;
import com.libdbm.bigdata.format.csv.CSVOptions;
import com.libdbm.bigdata.format.dataset.DatasetOptions;
import com.libdbm.bigdata.format.delta.DeltaOptions;
import com.libdbm.bigdata.format.iceberg.IcebergOptions;
import com.libdbm.bigdata.format.json.JSONOptions;
import com.libdbm.bigdata.format.parquet.ParquetOptions;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Tests that every option record of the library is a {@link Source}, and every writer one a {@link Sink}.
 */
class SourceTests {

    @Test
    void testEveryReaderOptionRecordIsASource() {
        final List<Source> sources = List.of(CSVOptions.defaults(), JSONOptions.defaults(), ParquetOptions.defaults(),
                AvroOptions.defaults(), ArrowOptions.defaults(), DeltaOptions.defaults(), IcebergOptions.defaults(),
                DatasetOptions.defaults());
        assertEquals(8, sources.size());
    }

    @Test
    void testEveryWriterOptionRecordIsASinkOfWhatItsWriteGives() {
        final List<Sink<Void>> files = List.of(CSVOptions.defaults(), JSONOptions.defaults(),
                ParquetOptions.defaults(), AvroOptions.defaults(), ArrowOptions.defaults());
        final List<Sink<Long>> tables = List.of(DeltaOptions.defaults(), IcebergOptions.defaults());
        assertEquals(5, files.size());
        assertEquals(2, tables.size());
    }

    @Test
    void testADatasetIsReadButNotWritten() {
        final Object options = DatasetOptions.defaults();
        assertFalse(options instanceof Sink<?>);
    }
}
