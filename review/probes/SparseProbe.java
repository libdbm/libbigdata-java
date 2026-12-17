import com.libdbm.bigdata.core.Table;
import com.libdbm.bigdata.format.parquet.ParquetFile;
import com.libdbm.bigdata.format.parquet.ParquetOptions;
import com.libdbm.bigdata.format.parquet.ParquetWriter;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Measures caller-thread allocations for one row of one open Parquet file. */
class SparseProbe {

    static final com.sun.management.ThreadMXBean ALLOC = (com.sun.management.ThreadMXBean) ManagementFactory
            .getThreadMXBean();
    static final List<String> COLS = List.of("id");
    static final int[] FIRST = {0};

    static void run(ParquetFile file, int reps) {
        long sum = 0;
        for (int i = 0; i < reps; i++) {
            sum += file.read(0, COLS, FIRST).value().size();
        }
        if (sum != reps) {
            throw new AssertionError("Expected one row per read");
        }
    }

    public static void main(String[] args) {
        var mem = new MemoryStorage();
        var loc = Location.parse("mem://review/test.parquet").value();
        var parquet = ParquetOptions.builder().rows(4).build();
        var writer = new ParquetWriter(parquet);
        var rows = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 16384; i++) {
            rows.add(Map.of("id", (long) i));
        }
        for (int groups : new int[]{1, 4096, 256, 1, 4096, 256, 1}) {
            writer.write(mem, loc, Table.rows("t", rows.subList(0, groups * 4)).value()).value();
            try (var f = ParquetFile.open(mem, loc, parquet).value()) {
                run(f, 1500);
                long before = ALLOC.getCurrentThreadAllocatedBytes();
                run(f, 3000);
                long bytes = ALLOC.getCurrentThreadAllocatedBytes() - before;
                System.out.printf("%d groups, %d bytes/read%n", f.groups().size(), bytes / 3000);
            }
        }
    }
}
