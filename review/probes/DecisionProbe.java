import com.libdbm.bigdata.core.Kind;
import com.libdbm.bigdata.core.Result;
import com.libdbm.bigdata.sql.EngineOptions;
import com.libdbm.bigdata.sql.SQLEngine;
import com.libdbm.bigdata.storage.Location;
import com.libdbm.bigdata.storage.MemoryStorage;
import com.libdbm.bigdata.storage.Mount;
import com.libdbm.bigdata.storage.StorageTransactionLog;
import com.libdbm.bigdata.storage.TransactionLog;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** Simulates lost replies using the public transaction log interface. */
class DecisionProbe {

    public static void main(String[] args) {
        for (int losses = 0; losses <= 2; losses++) {
            run(losses);
        }
    }

    private static void run(int losses) {
        System.out.println("Lost replies = " + losses);
        var mem = new MemoryStorage();
        var log = new StorageTransactionLog(new MemoryStorage(), Location.parse("mem://log/transactions").value());
        // The second reply, if needed, reconciles the first decision.
        var replies = new AtomicInteger(losses);
        var wrapped = (TransactionLog) Proxy.newProxyInstance(DecisionProbe.class.getClassLoader(),
                new Class<?>[]{TransactionLog.class}, (proxy, method, params) -> {
                    var result = method.invoke(log, params);
                    if (method.getName().equals("decide") && replies.getAndDecrement() > 0) {
                        System.out.println("Log result for " + params[1] + " = " + result);
                        return Result.fail(Kind.IO, "lost response");
                    }
                    return result;
                });
        var opts = EngineOptions.builder().readOnly(false).transactions(wrapped)
                .mounts(List.of(new Mount(mem, Location.parse("mem://test/root").value()))).build();
        try (var engine = SQLEngine.open(opts).value(); var session = engine.session()) {
            engine.execute("CREATE TABLE m AS SELECT 2 AS n").value();
            session.execute("BEGIN").value();
            session.execute("INSERT INTO m VALUES (3)").value();
            session.execute("COPY (SELECT 7 AS n) TO 'out.csv'").value();
            System.out.println("Caller sees " + session.execute("COMMIT"));
            try (var p = log.pending()) {
                System.out.println("Pending " + p.map(x -> x.value().decision()).toList());
            }
            System.out.println("Recovery " + engine.recover());
            System.out.println("File " + mem.stat(Location.parse("mem://test/root/out.csv").value()).value());
            System.out.println("Engine " + engine.execute("SELECT n FROM m ORDER BY n").value().rows());
        }
    }
}
