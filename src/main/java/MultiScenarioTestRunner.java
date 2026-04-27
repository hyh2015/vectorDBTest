import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class MultiScenarioTestRunner {
    private static final Logger logger = LoggerFactory.getLogger(MultiScenarioTestRunner.class);

    public static void main(String[] args) throws InterruptedException {
        ConfigManager config = ConfigManager.getInstance();

        String scenario = config.getProperty("test.scenario"); // 新增配置项: vector, text, or json
        int concurrency = config.getIntProperty("test.concurrency");
        long durationMs = config.getTestDurationMs();
        String tableName = config.getProperty("test.table.name");
        int limit = config.getIntProperty("test.limit");

        logger.info("Starting {} query test with concurrency={}, duration={} ms, table={}",
                scenario.toUpperCase(), concurrency, durationMs, tableName);

        ExecutorService executor = Executors.newFixedThreadPool(concurrency);
        CountDownLatch latch = new CountDownLatch(concurrency);

        long testStart = System.currentTimeMillis();

        for (int i = 0; i < concurrency; i++) {
            final String threadName = scenario.toUpperCase() + "-Query-" + i;
            executor.submit(() -> {
                Runnable task = null;
                switch (scenario.toLowerCase()) {
                    case "vector":
                        int vectorDim = config.getIntProperty("vector.dim");
                        task = new HNSWIdxQueryTask(threadName, durationMs, tableName, limit, vectorDim);
                        break;
                    case "text":
                        task = new TextIdxQueryTask(threadName, durationMs, tableName, limit);
                        break;
                    case "json":
                        task = new GinIdxQueryTask(threadName, durationMs, tableName, limit);
                        break;
                    default:
                        logger.error("Unknown test.scenario in config. Please use vector, text, or json.");
                        System.exit(1);
                }

                if (task != null) {
                    task.run();
                }
                latch.countDown();
            });
        }

        latch.await();
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        long testEnd = System.currentTimeMillis();
        logger.info("{} Test finished in {} ms", scenario.toUpperCase(), (testEnd - testStart));
    }
}