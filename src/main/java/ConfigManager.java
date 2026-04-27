import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public class ConfigManager {
    private static ConfigManager instance;
    private Properties props;

    private ConfigManager() {
        props = new Properties();
        try (InputStream is = getClass().getClassLoader().getResourceAsStream("dbconfig.properties")) {
            if (is == null) {
                throw new RuntimeException("config.properties not found in classpath");
            }
            props.load(is);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load config.properties", e);
        }
    }

    public static synchronized ConfigManager getInstance() {
        if (instance == null) {
            instance = new ConfigManager();
        }
        return instance;
    }

    public String getProperty(String key) {
        return props.getProperty(key);
    }

    public int getIntProperty(String key) {
        return Integer.parseInt(props.getProperty(key));
    }

    public double getDoubleProperty(String key) {
        return Double.parseDouble(props.getProperty(key));
    }

    public boolean getBooleanProperty(String key) {
        return Boolean.parseBoolean(props.getProperty(key));
    }

    // 统一数据库连接信息
    public String getDbDriver() {
        return props.getProperty("db.driver");
    }

    public String getDbUrl() {
        return props.getProperty("db.url");
    }

    public String getDbUser() {
        return props.getProperty("db.user");
    }

    public String getDbPassword() {
        return props.getProperty("db.password");
    }

    // 获取测试持续时间（毫秒）
    public long getTestDurationMs() {
        double hours = getDoubleProperty("test.duration.hours");
        return (long) (hours * 3600 * 1000);
    }
}