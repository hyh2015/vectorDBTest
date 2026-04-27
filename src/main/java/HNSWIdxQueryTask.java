import com.pgvector.PGvector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import java.sql.*;
import java.util.Random;
import java.util.UUID;

/**
 DROP TABLE IF EXISTS vector_query_test_record;

 CREATE TABLE vector_query_test_record (
 id BIGSERIAL PRIMARY KEY,               -- 1. 自增主键
 scenario VARCHAR(20),                   -- 2. 测试场景 (vector / text / json)
 thread_name VARCHAR(50),                -- 3. 线程名称
 mission_id VARCHAR(50),                 -- 4. 任务唯一ID
 query_condition TEXT,                   -- 5. 查询条件 (向量值 / 文本词 / JSON串)
 return_time_ms BIGINT,                  -- 6. 首次响应时间 (毫秒)
 fetch_time_ms BIGINT,                   -- 7. 完整获取时间 (毫秒)
 result_count INT,                       -- 8. 实际返回结果行数
 target_table VARCHAR(100),              -- 9. 测试目标表名
 concurrency INT,                        -- 10. 并发数
 limit_num INT,                          -- 11. LIMIT 限制数
 record_time TIMESTAMP DEFAULT now()     -- 12. 记录时间
 );
 */

public class HNSWIdxQueryTask implements Runnable {
    private static final Logger logger = LoggerFactory.getLogger(HNSWIdxQueryTask.class);
    private final String threadName;
    private final long durationMs;
    private final String targetTable;
    private final int limit;
    private final int vectorDim;

    public HNSWIdxQueryTask(String threadName, long durationMs, String targetTable, int limit, int vectorDim) {
        this.threadName = threadName;
        this.durationMs = durationMs;
        this.targetTable = targetTable;
        this.limit = limit;
        this.vectorDim = vectorDim;
    }

    @Override
    public void run() {
        ConfigManager config = ConfigManager.getInstance();
        Random rand = new Random();
        long endTime = System.currentTimeMillis() + durationMs;

        try (Connection conn = DriverManager.getConnection(config.getDbUrl(), config.getDbUser(), config.getDbPassword())) {
            PGvector.addVectorType(conn);

            String sqlTemplate = "SELECT _lid, begintime FROM " + targetTable + " ORDER BY embedding <=> ? LIMIT " + limit;
            PreparedStatement queryPstmt = conn.prepareStatement(sqlTemplate);

            String insertSql = "INSERT INTO vector_query_test_record " +
                    "(scenario, thread_name, mission_id, query_condition, return_time_ms, fetch_time_ms, result_count, target_table, concurrency, limit_num) " +
                    "VALUES ('vector', ?, ?, ?, ?, ?, ?, ?, ?, ?)";
            PreparedStatement insertPstmt = conn.prepareStatement(insertSql);

            while (System.currentTimeMillis() < endTime) {
                String missionId = UUID.randomUUID().toString().replaceAll("-", "").substring(0, 16);
                MDC.put("missionId", missionId);

                PGvector pgVector = new PGvector(generateRandomVector(vectorDim, rand));
                long returnTimeNs = 0, fetchTimeNs = 0;
                int rowCount = 0;

                try {
                    queryPstmt.setObject(1, pgVector);
                    long beforeReturn = System.nanoTime();
                    try (ResultSet rs = queryPstmt.executeQuery()) {
                        returnTimeNs = System.nanoTime() - beforeReturn;
                        while (rs.next()) rowCount++;
                        fetchTimeNs = System.nanoTime() - beforeReturn;
                    }

                    insertPstmt.setString(1, threadName);
                    insertPstmt.setString(2, missionId);

                    // 【关键优化点】：不再存入巨大的 pgVector.toString()，而是存入简短的标记占位符
                    String vectorPreview = "random_vector(" + vectorDim + "D)";
                    insertPstmt.setString(3, vectorPreview);

                    insertPstmt.setLong(4, returnTimeNs / 1_000_000);
                    insertPstmt.setLong(5, fetchTimeNs / 1_000_000);
                    insertPstmt.setInt(6, rowCount);
                    insertPstmt.setString(7, targetTable);
                    insertPstmt.setInt(8, config.getIntProperty("test.concurrency"));
                    insertPstmt.setInt(9, limit);
                    insertPstmt.executeUpdate();

                } catch (SQLException e) {
                    logger.error("Vector query failed: {}", e.getMessage());
                } finally {
                    MDC.remove("missionId");
                }
            }
        } catch (SQLException e) {
            logger.error("Connection error: {}", e.getMessage());
        }
    }

    private float[] generateRandomVector(int dim, Random rand) {
        float[] vec = new float[dim];
        for (int i = 0; i < dim; i++) vec[i] = rand.nextFloat();
        return vec;
    }
}