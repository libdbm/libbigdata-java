import com.libdbm.bigdata.storage.Decision;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.StorageTransactionLog;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Map;

/** Measures an empty pending list as the number of recently finished transactions grows. */
class HistoryProbe {

    private static final com.sun.management.ThreadMXBean ALLOC =
            (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();

    private static void checkEmpty(StorageTransactionLog log) {
        try (var pending = log.pending()) {
            if (pending.findAny().isPresent()) {
                throw new AssertionError("Unexpected pending record or read failure");
            }
        }
    }

    private static void measure(int count, StorageTransactionLog log) {
        for (int i = 0; i < 5; i++) {
            checkEmpty(log);
        }
        long[] times = new long[9];
        long[] bytes = new long[9];
        for (int i = 0; i < times.length; i++) {
            long before = ALLOC.getCurrentThreadAllocatedBytes();
            long start = System.nanoTime();
            checkEmpty(log);
            times[i] = System.nanoTime() - start;
            bytes[i] = ALLOC.getCurrentThreadAllocatedBytes() - before;
        }
        Arrays.sort(times);
        Arrays.sort(bytes);
        System.out.printf("%d finished, median %.3f ms, median %d bytes%n", count, times[4] / 1e6, bytes[4]);
    }

    public static void main(String[] args) {
        var log = new StorageTransactionLog(new MemoryStorage(), Location.parse("mem://review/log").value());
        int count = 0;
        for (int target : new int[]{0, 1000, 10000, 100000}) {
            while (count < target) {
                String id = "tx" + count++;
                log.intend(id, Map.of()).value();
                log.decide(id, Decision.ABORTED).value();
                log.finish(id).value();
            }
            measure(count, log);
        }
    }
}
