package com.etl.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Redis主从连接池
 * 使用连接池模式管理Redis连接
 * 实现单例模式确保全局唯一实例
 */
public class RedisMasterSlavePool {
    private static final Logger logger = LoggerFactory.getLogger(RedisMasterSlavePool.class);
    
    // 单例实例
    private static volatile RedisMasterSlavePool instance;
    
    private final JedisPool masterPool;
    private final List<JedisPool> slavePools;
    private final AtomicInteger slaveIndex = new AtomicInteger(0);
    private final int db;
    
    /**
     * 私有构造函数，防止外部直接实例化
     */
    private RedisMasterSlavePool(String masterHost, int masterPort, List<String> slaveHosts, int db) {
        this(masterHost, masterPort, slaveHosts, db, null);
    }
    
    /**
     * 私有构造函数，防止外部直接实例化
     */
    private RedisMasterSlavePool(String masterHost, int masterPort, List<String> slaveHosts, int db, String password) {
        this.db = db;
        
        // 配置连接池参数
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(60); // 最大连接数
        poolConfig.setMaxIdle(20); // 最大空闲连接数
        poolConfig.setMinIdle(10); // 最小空闲连接数
        // 设置合理的等待时间（5秒）
        poolConfig.setMaxWait(Duration.ofSeconds(5));
        poolConfig.setTestOnBorrow(true); // 连接测试
        poolConfig.setTestOnReturn(true); // 归还连接时测试
        poolConfig.setTestWhileIdle(true); // 空闲连接测试

        // 设置空闲连接检查
        poolConfig.setTimeBetweenEvictionRuns(Duration.ofSeconds(30));
        poolConfig.setMinEvictableIdleTime(Duration.ofMinutes(1));
        
        // 创建主节点连接池
        try {
            this.masterPool = new JedisPool(poolConfig, masterHost, masterPort, 2000, password, db);
            logger.info("Redis主节点连接池创建成功: {}:{}", masterHost, masterPort);
        } catch (Exception e) {
            logger.error("Redis主节点连接池创建失败: {}:{} - {}", masterHost, masterPort, e.getMessage());
            throw new RuntimeException("Redis主节点连接失败", e);
        }
        
        // 创建从节点连接池
        this.slavePools = new java.util.ArrayList<>();
        for (String host : slaveHosts) {
            String[] parts = host.split(":");
            String hostname = parts[0];
            int port = Integer.parseInt(parts[1]);
            this.slavePools.add(new JedisPool(poolConfig, hostname, port, 2000, password, db));
        }
        
        logger.info("Redis连接池初始化完成 - 主节点: {}:{}, 从节点数量: {}", masterHost, masterPort, slavePools.size());
    }
    
    /**
     * 获取单例实例（双重检查锁定）
     * 
     * @param masterHost 主节点主机
     * @param masterPort 主节点端口
     * @param slaveHosts 从节点列表
     * @param db 数据库编号
     * @return RedisMasterSlavePool单例实例
     */
    public static RedisMasterSlavePool getInstance(String masterHost, int masterPort, List<String> slaveHosts, int db) {
        if (instance == null) {
            synchronized (RedisMasterSlavePool.class) {
                if (instance == null) {
                    instance = new RedisMasterSlavePool(masterHost, masterPort, slaveHosts, db);
                }
            }
        }
        return instance;
    }
    
    /**
     * 获取单例实例（双重检查锁定）
     * 
     * @param masterHost 主节点主机
     * @param masterPort 主节点端口
     * @param slaveHosts 从节点列表
     * @param db 数据库编号
     * @param password 密码
     * @return RedisMasterSlavePool单例实例
     */
    public static RedisMasterSlavePool getInstance(String masterHost, int masterPort, List<String> slaveHosts, int db, String password) {
        if (instance == null) {
            synchronized (RedisMasterSlavePool.class) {
                if (instance == null) {
                    instance = new RedisMasterSlavePool(masterHost, masterPort, slaveHosts, db, password);
                }
            }
        }
        return instance;
    }
    
    /**
     * 获取已存在的实例
     * 
     * @return RedisMasterSlavePool实例，如果尚未创建则返回null
     */
    public static RedisMasterSlavePool getInstance() {
        return instance;
    }
    
    /**
     * 获取主节点连接
     */
    public Jedis getMasterConnection() {
        return masterPool.getResource();
    }
    
    /**
     * 获取从节点连接（轮询）
     */
    public Jedis getSlaveConnection() {
        if (slavePools.isEmpty()) {
            return getMasterConnection();
        }
        
        int index = slaveIndex.getAndIncrement() % slavePools.size();
        return slavePools.get(index).getResource();
    }
    
    /**
     * 获取主节点连接（自动关闭）
     */
    public AutoCloseableJedis getMasterConnectionAutoClose() {
        return new AutoCloseableJedis(getMasterConnection());
    }
    
    /**
     * 获取从节点连接（自动关闭）
     */
    public AutoCloseableJedis getSlaveConnectionAutoClose() {
        return new AutoCloseableJedis(getSlaveConnection());
    }
    
    /**
     * 关闭连接池
     */
    public void close() {
        if (masterPool != null && !masterPool.isClosed()) {
            masterPool.close();
        }
        
        for (JedisPool slavePool : slavePools) {
            if (slavePool != null && !slavePool.isClosed()) {
                slavePool.close();
            }
        }
        
        logger.info("Redis连接池已关闭");
    }
    
    /**
     * 自动关闭的Jedis连接包装类
     */
    public static class AutoCloseableJedis implements AutoCloseable {
        private final Jedis jedis;
        
        public AutoCloseableJedis(Jedis jedis) {
            this.jedis = jedis;
        }
        
        public Jedis getJedis() {
            return jedis;
        }
        
        @Override
        public void close() {
            if (jedis != null) {
                jedis.close();
            }
        }
    }
}