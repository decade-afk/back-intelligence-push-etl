package com.etl.util;

import com.etl.config.Settings;
import com.zaxxer.hikari.HikariDataSource;
import org.hibernate.Session;
import org.hibernate.SessionFactory;
import com.vladmihalcea.hibernate.type.json.JsonBinaryType;
import com.vladmihalcea.hibernate.type.json.JsonStringType;
import org.hibernate.cfg.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * 统一数据库管理器
 * 使用单例模式和工厂模式管理不同类型的数据库连接
 * 实现单例模式确保全局唯一实例
 */
public class UnifiedDatabaseManager implements Serializable {
    private static final Logger logger = LoggerFactory.getLogger(UnifiedDatabaseManager.class);
    
    // 单例实例
    private static volatile UnifiedDatabaseManager instance;
    
    private final Map<String, HikariDataSource> dataSources = new HashMap<>();
    private final Map<String, SessionFactory> sessionFactories;
    private final Settings settings;
    
    /**
     * 私有构造函数，防止外部直接实例化
     */
    private UnifiedDatabaseManager() {
        this.settings = Settings.getInstance();
        this.sessionFactories = new HashMap<>();
        initializeDatabaseManagers();
    }

    /**
     * 获取单例实例（双重检查锁定）
     * 
     * @return UnifiedDatabaseManager单例实例
     */
    public static UnifiedDatabaseManager getInstance() {
        if (instance == null) {
            synchronized (UnifiedDatabaseManager.class) {
                if (instance == null) {
                    instance = new UnifiedDatabaseManager();
                }
            }
        }
        return instance;
    }
    
    /**
     * 初始化数据库管理器
     */
    private void initializeDatabaseManagers() {
        try {
            logger.info("开始初始化数据库管理器，配置数量: {}", this.settings.getDatabaseConfigs().size());

            for (Map.Entry<String, Settings.DatabaseConfig> entry : settings.getDatabaseConfigs().entrySet()) {
                String name = entry.getKey();
                Settings.DatabaseConfig config = entry.getValue();
                
                logger.info("正在初始化数据库管理器: {}", name);
                SessionFactory sessionFactory = createSessionFactory(config);
                this.sessionFactories.put(name, sessionFactory);
                
                logger.info("数据库管理器初始化完成: {}", name);
            }

            logger.info("所有数据库管理器初始化完成，共 {} 个", this.sessionFactories.size());
        } catch (Exception e) {
            logger.error("初始化数据库管理器失败: {}", e.getMessage(), e);
            throw new RuntimeException("初始化数据库管理器失败", e);
        }
    }


    private void addAnnotatedClasses(Configuration config, Settings.DatabaseConfig dbConfig) {
        if (dbConfig.getEntityClasses() != null && !dbConfig.getEntityClasses().isEmpty()) {
            logger.debug("为数据库 {} 加载 {} 个实体类", 
                dbConfig.getDatabase(), dbConfig.getEntityClasses().size());
            
            for (String className : dbConfig.getEntityClasses()) {
                try {
                    Class<?> entityClass = Class.forName(className);
                    config.addAnnotatedClass(entityClass);
                    logger.trace("已注册实体类: {}", className);
                } catch (ClassNotFoundException e) {
                    logger.error("实体类加载失败: {}", className, e);
                    throw new RuntimeException("无法加载实体类: " + className, e);
                }
            }
        } else {
            logger.warn("未为数据库 {} 配置实体类", dbConfig.getDatabase());
        }
    }
    
    /**
     * 创建Hibernate SessionFactory with HikariCP
     */
    private SessionFactory createSessionFactory(Settings.DatabaseConfig config) {
        HikariDataSource dataSource = null;
        try {
            logger.info("开始创建SessionFactory，数据库类型: {}", config.getType());
            
            Configuration hibernateConfig = new Configuration();
            
            // 设置数据库连接属性
            if (config.getUrl() != null && !config.getUrl().isEmpty()) {
                // 解析连接URL
                String url = config.getUrl();
                logger.info("使用URL配置连接数据库: {}", url.replaceAll(":[^:@]*@", ":****@"));
                
                if (url.startsWith("postgresql")) {
                    hibernateConfig.setProperty("hibernate.dialect", "org.hibernate.dialect.PostgreSQLDialect");
                    hibernateConfig.setProperty("hibernate.connection.driver_class", "org.postgresql.Driver");
                    hibernateConfig.setProperty("hibernate.connection.url", url);
                }
            } else {
                // 使用分离的配置
                String connectionUrl = String.format("jdbc:postgresql://%s:%d/%s", 
                    config.getHost(), config.getPort(), config.getDatabase());
                logger.info("使用分离配置连接数据库: {}@{}:{}/{}", 
                    config.getUser(), config.getHost(), config.getPort(), config.getDatabase());
                
                hibernateConfig.setProperty("hibernate.dialect", "org.hibernate.dialect.PostgreSQLDialect");
                hibernateConfig.setProperty("hibernate.connection.driver_class", "org.postgresql.Driver");
                hibernateConfig.setProperty("hibernate.connection.url", connectionUrl);
                hibernateConfig.setProperty("hibernate.connection.username", config.getUser());
                hibernateConfig.setProperty("hibernate.connection.password", config.getPassword());
            }

            // 通用配置
            hibernateConfig.setProperty("hibernate.show_sql", "false");
            hibernateConfig.setProperty("hibernate.format_sql", "true");
            hibernateConfig.setProperty("hibernate.hbm2ddl.auto", "validate");
            hibernateConfig.setProperty("hibernate.current_session_context_class", "thread");
           
            // HikariCP连接池配置
            hibernateConfig.setProperty("hibernate.connection.provider_class", "org.hibernate.hikaricp.internal.HikariCPConnectionProvider");
            hibernateConfig.setProperty("hibernate.hikari.maximumPoolSize", "60");
            hibernateConfig.setProperty("hibernate.hikari.minimumIdle", "20");
            hibernateConfig.setProperty("hibernate.hikari.idleTimeout", "300000");
            hibernateConfig.setProperty("hibernate.hikari.connectionTimeout", "30000");
            hibernateConfig.setProperty("hibernate.hikari.maxLifetime", "1800000");
            hibernateConfig.setProperty("hibernate.hikari.leakDetectionThreshold", "60000");
           
            // 添加 PostgreSQL JSONB 支持
            hibernateConfig.registerTypeOverride(new JsonBinaryType());
            hibernateConfig.registerTypeOverride(new JsonStringType());
            
            // 添加实体类到Hibernate配置
            addAnnotatedClasses(hibernateConfig, config);
            
            SessionFactory sessionFactory = hibernateConfig.buildSessionFactory();
                
            logger.info("SessionFactory创建成功 - 数据库: {}, 连接池: HikariCP", config.getDatabase());
            return sessionFactory;
            
        } catch (Exception e) {
            // 如果创建失败，清理数据源
            if (dataSource != null && !dataSource.isClosed()) {
                dataSource.close();
                dataSources.remove(config.getDatabase());
            }
            logger.error("创建SessionFactory失败 - 数据库: {}, 错误: {}", 
                config.getDatabase(), e.getMessage(), e);
            throw new RuntimeException("无法创建数据库连接: " + config.getDatabase(), e);
        }
    }
    
    /**
     * 获取数据库管理器
     */
    public SessionFactory getManager(String name) {
        SessionFactory sessionFactory = sessionFactories.get(name);
        if (sessionFactory == null) {
            throw new IllegalArgumentException("未找到数据库管理器: " + name);
        }
        return sessionFactory;
    }
    
    /**
     * 获取数据库会话
     */
    public Session getSession(String name) {
        return getManager(name).getCurrentSession();
    }
    
    /**
     * 获取自动关闭的会话
     */
    public AutoCloseableSession getSessionAutoClose(String name) {
        Session session = getManager(name).openSession();
        return new AutoCloseableSession(session);
    }
    
    /**
     * 获取数据源统计信息
     */
    public String getDataSourceStats(String name) {
        HikariDataSource dataSource = dataSources.get(name);
        if (dataSource != null && !dataSource.isClosed()) {
            return String.format("DataSource[%s] - Active: %d, Idle: %d, Total: %d, Waiting: %d",
                name,
                dataSource.getHikariPoolMXBean().getActiveConnections(),
                dataSource.getHikariPoolMXBean().getIdleConnections(),
                dataSource.getHikariPoolMXBean().getTotalConnections(),
                dataSource.getHikariPoolMXBean().getThreadsAwaitingConnection()
            );
        }
        return "DataSource not found or closed: " + name;
    }
    
    /**
     * 获取所有数据源统计信息
     */
    public void printAllDataSourceStats() {
        for (String name : dataSources.keySet()) {
            logger.info(getDataSourceStats(name));
        }
    }
    
    /**
     * 检查数据源健康状态
     */
    public boolean isDataSourceHealthy(String name) {
        HikariDataSource dataSource = dataSources.get(name);
        if (dataSource != null && !dataSource.isClosed()) {
            try {
                // 尝试获取连接并立即释放
                dataSource.getConnection().close();
                return true;
            } catch (Exception e) {
                logger.warn("数据源健康检查失败: {} - {}", name, e.getMessage());
                return false;
            }
        }
        return false;
    }
    
    /**
     * 关闭所有数据库连接和数据源
     */
    public void close() {
        // 先关闭SessionFactory
        for (Map.Entry<String, SessionFactory> entry : sessionFactories.entrySet()) {
            try {
                SessionFactory sessionFactory = entry.getValue();
                if (sessionFactory != null && !sessionFactory.isClosed()) {
                    sessionFactory.close();
                    logger.info("SessionFactory已关闭: {}", entry.getKey());
                }
            } catch (Exception e) {
                logger.error("关闭SessionFactory失败: {} - {}", entry.getKey(), e.getMessage(), e);
            }
        }
        // sessionFactories.clear();
        
        // // 再关闭HikariCP数据源
        // for (Map.Entry<String, HikariDataSource> entry : dataSources.entrySet()) {
        //     try {
        //         HikariDataSource dataSource = entry.getValue();
        //         if (dataSource != null && !dataSource.isClosed()) {
        //             // 打印最终统计信息
        //             logger.info("关闭前统计 - {}", getDataSourceStats(entry.getKey()));
        //             dataSource.close();
        //             logger.info("HikariCP数据源已关闭: {}", entry.getKey());
        //         }
        //     } catch (Exception e) {
        //         logger.error("关闭HikariCP数据源失败: {} - {}", entry.getKey(), e.getMessage(), e);
        //     }
        // }
        // dataSources.clear();
        
        // logger.info("所有数据库连接和连接池已关闭");
    }
    
    /**
     * 重置单例实例（主要用于测试或重新初始化）
     */
    public static void resetInstance() {
        synchronized (UnifiedDatabaseManager.class) {
            if (instance != null) {
                instance.close();
                instance = null;
            }
        }
    }
    
    /**
     * 自动关闭的Session包装类
     */
    public static class AutoCloseableSession implements AutoCloseable, Serializable {
        private final Session session;
        
        public AutoCloseableSession(Session session) {
            this.session = session;
        }
        
        public Session getSession() {
            return session;
        }
        
        @Override
        public void close() {
            if (session != null && session.isOpen()) {
                session.close();
            }
        }
    }
}


/*
 * 
 * 
 * 使用案例（单例模式）
 * public static void main(String[] args) {
 *     // 获取单例实例
 *     UnifiedDatabaseManager dbManager = UnifiedDatabaseManager.getInstance();
 *     try (AutoCloseableSession session = dbManager.getSessionAutoClose("twitter_db")) {
 *         // 使用session进行数据库操作
 *         Account account = new Account();
 *         account.setUsername("admin");
 *         account.setPassword("password");
 *         session.save(account);
 *         session.flush();
 *         session.clear();
 *         Account result = session.get(Account.class, account.getId());
 *         System.out.println(result);
 *         // 提交事务
 *         session.getTransaction().commit();
 *     } catch (Exception e) {
 *         e.printStackTrace();
 *     }
 *     // 注意：单例模式下不需要手动调用close()，除非应用程序关闭
 *     // 如果需要重新初始化，可以调用：UnifiedDatabaseManager.resetInstance();
 * 
 */