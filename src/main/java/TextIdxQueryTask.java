import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import java.sql.*;
import java.util.Random;
import java.util.UUID;

public class TextIdxQueryTask implements Runnable {
    private static final Logger logger = LoggerFactory.getLogger(TextIdxQueryTask.class);
    private final String threadName;
    private final long durationMs;
    private final String targetTable;
    private final int limit;

    public TextIdxQueryTask(String threadName, long durationMs, String targetTable, int limit) {
        this.threadName = threadName;
        this.durationMs = durationMs;
        this.targetTable = targetTable;
        this.limit = limit;
    }

    @Override
    public void run() {
        ConfigManager config = ConfigManager.getInstance();
        Random rand = new Random();
        long endTime = System.currentTimeMillis() + durationMs;

        try (Connection conn = DriverManager.getConnection(config.getDbUrl(), config.getDbUser(), config.getDbPassword())) {
            // PGroonga 全文索引查询
            String sqlTemplate = "SELECT _lid, begintime FROM " + targetTable + " WHERE content &@ ? LIMIT " + limit;
            PreparedStatement queryPstmt = conn.prepareStatement(sqlTemplate);

            String insertSql = "INSERT INTO vector_query_test_record " +
                    "(scenario, thread_name, mission_id, query_condition, return_time_ms, fetch_time_ms, result_count, target_table, concurrency, limit_num) " +
                    "VALUES ('text', ?, ?, ?, ?, ?, ?, ?, ?, ?)";
            PreparedStatement insertPstmt = conn.prepareStatement(insertSql);

            while (System.currentTimeMillis() < endTime) {
                String missionId = UUID.randomUUID().toString().replaceAll("-", "").substring(0, 16);
                MDC.put("missionId", missionId);

                // 随机生成 2 个汉字作为全文检索词
                String keyword = String.valueOf((char)(19968 + rand.nextInt(20928))) +
                        String.valueOf((char)(19968 + rand.nextInt(20928)));

                long returnTimeNs = 0, fetchTimeNs = 0;
                int rowCount = 0;

                try {
                    queryPstmt.setString(1, keyword);
                    long beforeReturn = System.nanoTime();
                    try (ResultSet rs = queryPstmt.executeQuery()) {
                        returnTimeNs = System.nanoTime() - beforeReturn;
                        while (rs.next()) rowCount++;
                        fetchTimeNs = System.nanoTime() - beforeReturn;
                    }

                    insertPstmt.setString(1, threadName);
                    insertPstmt.setString(2, missionId);
                    insertPstmt.setString(3, keyword);
                    insertPstmt.setLong(4, returnTimeNs / 1_000_000);
                    insertPstmt.setLong(5, fetchTimeNs / 1_000_000);
                    insertPstmt.setInt(6, rowCount);
                    insertPstmt.setString(7, targetTable);
                    insertPstmt.setInt(8, config.getIntProperty("test.concurrency"));
                    insertPstmt.setInt(9, limit);
                    insertPstmt.executeUpdate();

                } catch (SQLException e) {
                    logger.error("Text query failed: {}", e.getMessage());
                } finally {
                    MDC.remove("missionId");
                }
            }
        } catch (SQLException e) {
            logger.error("Connection error: {}", e.getMessage());
        }
    }
}