package com.etl.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.InputStream;
import java.io.Serializable;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 应用程序配置类
 * 使用单例模式确保全局唯一配置实例
 * 从application.yaml文件读取配置
 */
public class Settings implements Serializable {
    private static final Logger logger = LoggerFactory.getLogger(Settings.class);
    private static volatile Settings instance;
    
    // 配置数据
    private Map<String, Object> config;
    
    // Kafka配置
    private String kafkaBootstrapServers;
    private String kafkaTopic;
    private String kafkaGroupId;
    
    // Redis配置
    private String redisMasterHost;
    private int redisMasterPort;
    private List<String> redisSlaveHosts;
    private int redisDb;
    private String redisPassword;
    
    // 数据库配置
    private Map<String, DatabaseConfig> databaseConfigs;
    private String pgConfig;
    
    // 配置文件路径
    private String pfConfig;
    
    // RabbitMQ配置
    private String rabbitmqConfig;
    private List<String> sourceQueues;
    private Map<String, String> targetQueueConfig;
    
    // 日志配置
    private String loggingFormat;
    private Map<String, Object> loggingConfig;
    
    // 处理配置
    private Map<String, Object> processingConfig;
    
    // 数据提取配置
    private Map<String, Object> dataExtractionConfig;

    private Settings() {
        // 加载YAML配置文件
        loadConfiguration();
        
        // 从配置中读取各项配置
        initializeFromConfig();
    }
    
    /**
     * 加载YAML配置文件
     */
    private void loadConfiguration() {
        try {
            Yaml yaml = new Yaml();
            InputStream inputStream = getClass().getClassLoader().getResourceAsStream("application.yaml");
            if (inputStream != null) {
                this.config = yaml.load(inputStream);
                logger.info("成功加载application.yaml配置文件");
            } else {
                logger.warn("未找到application.yaml配置文件，使用默认配置");
                this.config = new HashMap<>();
            }
        } catch (Exception e) {
            logger.error("加载配置文件失败: {}", e.getMessage(), e);
            this.config = new HashMap<>();
        }
    }
    
    /**
     * 从配置中初始化各项配置
     */
    @SuppressWarnings("unchecked")
    private void initializeFromConfig() {
        // Kafka配置
        Map<String, Object> kafkaConfig = (Map<String, Object>) config.get("kafka");
        Map<String, Object> kafkaBootstrapConfig = (Map<String, Object>) kafkaConfig.get("bootstrap");
        this.kafkaBootstrapServers = (String) kafkaBootstrapConfig.get("servers");
        this.kafkaTopic = (String) kafkaConfig.get("topic");
        Map<String, Object> kafkaGroupConfig = (Map<String, Object>) kafkaConfig.get("group");
        this.kafkaGroupId = (String) kafkaGroupConfig.get("id");

        // Redis配置
        Map<String, Object> redisConfig = (Map<String, Object>) config.get("redis");
        Map<String, Object> redisMasterConfig = (Map<String, Object>) redisConfig.get("master");
        this.redisMasterHost = (String) redisMasterConfig.get("host");
        this.redisMasterPort = (int) redisMasterConfig.get("port");
        this.redisSlaveHosts = (List<String>) redisConfig.get("slaves");
        this.redisDb = (int) redisConfig.get("db");
        this.redisPassword = (String) redisConfig.get("password");
        
        // 数据库配置
        Map<String, Object> dbConfig = (Map<String, Object>) config.get("database");
        this.pgConfig = "postgresql://" +
                ((Map<String, Object>) dbConfig.get("twitter")).get("user") + ":" +
                ((Map<String, Object>) dbConfig.get("twitter")).get("password") + "@" +
                ((Map<String, Object>) dbConfig.get("twitter")).get("host") + ":" +
                ((Map<String, Object>) dbConfig.get("twitter")).get("port") + "/" +
                ((Map<String, Object>) dbConfig.get("twitter")).get("name");
        this.databaseConfigs = initializeDatabaseConfigs(dbConfig);
        
        // 配置文件路径
        this.pfConfig = getStringValue(this.config, "pf_config", "config/profile.yaml");
        
        // RabbitMQ配置
        Map<String, Object> rabbitConfig = (Map<String, Object>) config.get("rabbitmq");
        this.rabbitmqConfig = String.format("amqp://%s:%s@%s:%d/%s",
                rabbitConfig.get("user"),
                rabbitConfig.get("password"),
                rabbitConfig.get("host"),
                rabbitConfig.get("port"),
                rabbitConfig.get("vhost"));
        Map<String, Object> sourceConfig = (Map<String, Object>) rabbitConfig.get("source");
        this.sourceQueues = (List<String>) sourceConfig.get("queues");
        Map<String, Object> targetConfig = (Map<String, Object>) rabbitConfig.get("target");
        this.targetQueueConfig = new HashMap<>();
        this.targetQueueConfig.put("queue_name", (String) targetConfig.get("queue_name"));
        this.targetQueueConfig.put("exchange_name", (String) targetConfig.get("exchange_name"));
        this.targetQueueConfig.put("routing_key", (String) targetConfig.get("routing_key"));
        
        // 日志配置
        Map<String, Object> loggingSection = getConfigValue("logging", Map.class);
        this.loggingFormat = getStringValue(loggingSection, "format", "json");
        this.loggingConfig = new HashMap<>();
        this.loggingConfig.put("level", getStringValue(loggingSection, "level", "INFO"));
        this.loggingConfig.put("format", getStringValue(loggingSection, "pattern", "%(asctime)s - %(name)s - %(levelname)s - %(message)s"));
        
        // 处理配置
        Map<String, Object> processingSection = getConfigValue("processing", Map.class);
        this.processingConfig = new HashMap<>();
        this.processingConfig.put("prefetch_count", getIntValue(processingSection, "prefetch_count", 1));
        this.processingConfig.put("enable_retry", getBooleanValue(processingSection, "enable_retry", true));
        this.processingConfig.put("max_retry_attempts", getIntValue(processingSection, "max_retry_attempts", 3));
        this.processingConfig.put("retry_delay", getIntValue(processingSection, "retry_delay", 5));
        
        // 数据提取配置
        Map<String, Object> extractionSection = getConfigValue("data_extraction", Map.class);
        this.dataExtractionConfig = new HashMap<>();
        Map<String, Object> profileMap = getConfigValue(extractionSection, "profile", Map.class);
        if (profileMap != null) {
            List<String> extractFields = getListValue(profileMap, "extract_fields", String.class, 
                Arrays.asList("twitter_id", "name", "screen_name", "description", "followers_count", 
                             "following_count", "location", "verified", "created_at", 
                             "profile_image_url", "profile_banner_url"));
            Map<String, Object> profileConfig = new HashMap<>();
            profileConfig.put("extract_fields", extractFields);
            this.dataExtractionConfig.put("profile", profileConfig);
        }
    }
    
    /**
     * 初始化数据库配置
     */
    @SuppressWarnings("unchecked")
    private Map<String, DatabaseConfig> initializeDatabaseConfigs(Map<String, Object> dbConfig) {
        Map<String, DatabaseConfig> configs = new HashMap<>();

        if (dbConfig != null) {
            // Twitter数据库配置
            Map<String, Object> twitterConfig = getConfigValue(dbConfig, "twitter", Map.class);
            if (twitterConfig != null) {
                DatabaseConfig twitter = new DatabaseConfig();
                twitter.setType("postgresql");
                twitter.setHost(getStringValue(twitterConfig, "host", "localhost"));
                twitter.setPort(getIntValue(twitterConfig, "port", 5432));
                twitter.setDatabase(getStringValue(twitterConfig, "name", "twitter"));
                twitter.setUser(getStringValue(twitterConfig, "user", ""));
                twitter.setPassword(getStringValue(twitterConfig, "password", ""));
                twitter.setEntityClasses(getListValue(twitterConfig, "entity_classes", String.class, Arrays.asList()));
                configs.put("twitter_db", twitter);
            }
            
            // Intelligence数据库配置
            Map<String, Object> intelligenceConfig = getConfigValue(dbConfig, "intelligence", Map.class);
            if (intelligenceConfig != null) {
                DatabaseConfig intelligence = new DatabaseConfig();
                intelligence.setType("postgresql");
                intelligence.setHost(getStringValue(intelligenceConfig, "host", "localhost"));
                intelligence.setPort(getIntValue(intelligenceConfig, "port", 5432));
                intelligence.setDatabase(getStringValue(intelligenceConfig, "name", "intelligence"));
                intelligence.setUser(getStringValue(intelligenceConfig, "user", ""));
                intelligence.setPassword(getStringValue(intelligenceConfig, "password", ""));
                intelligence.setEntityClasses(getListValue(intelligenceConfig, "entity_classes", String.class, Arrays.asList()));
                configs.put("intelligence_db", intelligence);
            }
            
            // Subset数据库配置
            Map<String, Object> subsetConfig = getConfigValue(dbConfig, "subset", Map.class);
            if (subsetConfig != null) {
                DatabaseConfig subset = new DatabaseConfig();
                subset.setType("postgresql");
                subset.setHost(getStringValue(subsetConfig, "host", "localhost"));
                subset.setPort(getIntValue(subsetConfig, "port", 5432));
                subset.setDatabase(getStringValue(subsetConfig, "name", "dogex_test"));
                subset.setUser(getStringValue(subsetConfig, "user", ""));
                subset.setPassword(getStringValue(subsetConfig, "password", ""));
                subset.setEntityClasses(getListValue(subsetConfig, "entity_classes", String.class, Arrays.asList()));
                configs.put("subset_db", subset);
            }
        }
        
        return configs;
    }
    
    // 配置读取辅助方法
    @SuppressWarnings("unchecked")
    private <T> T getConfigValue(String key, Class<T> type) {
        return getConfigValue(this.config, key, type);
    }
    
    @SuppressWarnings("unchecked")
    private <T> T getConfigValue(Map<String, Object> map, String key, Class<T> type) {
        if (map == null) return null;
        
        // 处理嵌套键，如 "spider.url"
        if (key.contains(".")) {
            String[] keys = key.split("\\.");
            Object current = map;
            for (String k : keys) {
                if (current instanceof Map) {
                    current = ((Map<String, Object>) current).get(k);
                } else {
                    return null;
                }
            }
            return type.isInstance(current) ? type.cast(current) : null;
        }
        
        Object value = map.get(key);
        return type.isInstance(value) ? type.cast(value) : null;
    }
    
    private String getStringValue(Map<String, Object> map, String key, String defaultValue) {
        String value = getConfigValue(map, key, String.class);
        if (value != null) {
            // 处理环境变量替换
            value = resolveEnvironmentVariables(value);
        }
        return value != null ? value : defaultValue;
    }
    
    /**
     * 解析环境变量，格式为 ${ENV_VAR:default_value}
     */
    private String resolveEnvironmentVariables(String value) {
        if (value == null || !value.contains("${")) {
            return value;
        }
        
        // 匹配 ${ENV_VAR:default_value} 格式
        java.util.regex.Pattern pattern = java.util.regex.Pattern.compile("\\$\\{([^:}]+)(?::([^}]*))?\\}");
        java.util.regex.Matcher matcher = pattern.matcher(value);
        
        StringBuffer result = new StringBuffer();
        while (matcher.find()) {
            String envVar = matcher.group(1);
            String defaultValue = matcher.group(2);
            
            String envValue = System.getenv(envVar);
            String replacement = envValue != null ? envValue : (defaultValue != null ? defaultValue : "");
            
            matcher.appendReplacement(result, java.util.regex.Matcher.quoteReplacement(replacement));
        }
        matcher.appendTail(result);
        
        return result.toString();
    }
    
    private int getIntValue(Map<String, Object> map, String key, int defaultValue) {
        Object value = map != null ? map.get(key) : null;
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        return defaultValue;
    }
    
    private boolean getBooleanValue(Map<String, Object> map, String key, boolean defaultValue) {
        Object value = map != null ? map.get(key) : null;
        if (value instanceof Boolean) {
            return (Boolean) value;
        }
        return defaultValue;
    }
    
    @SuppressWarnings("unchecked")
    private <T> List<T> getListValue(Map<String, Object> map, String key, Class<T> elementType, List<T> defaultValue) {
        List<?> value = getConfigValue(map, key, List.class);
        if (value != null && !value.isEmpty()) {
            // 检查所有元素是否都是指定类型
            for (Object item : value) {
                if (!elementType.isInstance(item)) {
                    return defaultValue;
                }
            }
            return (List<T>) value;
        }
        return defaultValue;
    }
    
    public static Settings getInstance() {
        if (instance == null) {
            synchronized (Settings.class) {
                if (instance == null) {
                    instance = new Settings();
                }
            }
        }
        return instance;
    }
    
    // Getters
    public String getKafkaBootstrapServers() { return kafkaBootstrapServers; }
    public String getKafkaTopic() { return kafkaTopic; }
    public String getKafkaGroupId() { return kafkaGroupId; }
    public String getRedisMasterHost() { return redisMasterHost; }
    public int getRedisMasterPort() { return redisMasterPort; }
    public List<String> getRedisSlaveHosts() { return redisSlaveHosts; }
    public int getRedisDb() { return redisDb; }
    public String getRedisPassword() { return redisPassword; }
    public Map<String, DatabaseConfig> getDatabaseConfigs() { return databaseConfigs; }
    public String getPgConfig() { return pgConfig; }
    public String getPfConfig() { return pfConfig; }
    public String getRabbitmqConfig() { return rabbitmqConfig; }
    public List<String> getSourceQueues() { return sourceQueues; }
    public Map<String, String> getTargetQueueConfig() { return targetQueueConfig; }
    public String getLoggingFormat() { return loggingFormat; }
    public Map<String, Object> getLoggingConfig() { return loggingConfig; }
    public Map<String, Object> getProcessingConfig() { return processingConfig; }
    public Map<String, Object> getDataExtractionConfig() { return dataExtractionConfig; }
    
    /**
     * 数据库配置内部类
     */
    public static class DatabaseConfig implements Serializable {
        private String type;
        private String url;
        private String host;
        private int port;
        private String user;
        private String password;
        private String database;
        private List<String> entityClasses;
        
        // Getters and Setters
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getUrl() { return url; }
        public void setUrl(String url) { this.url = url; }
        public String getHost() { return host; }
        public void setHost(String host) { this.host = host; }
        public int getPort() { return port; }
        public void setPort(int port) { this.port = port; }
        public String getUser() { return user; }
        public void setUser(String user) { this.user = user; }
        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }
        public String getDatabase() { return database; }
        public void setDatabase(String database) { this.database = database; }
        public List<String> getEntityClasses() { return entityClasses; }
        public void setEntityClasses(List<String> entityClasses) { this.entityClasses = entityClasses; }
    }
} 