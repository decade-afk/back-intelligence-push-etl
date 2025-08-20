package com.etl.util;

import com.rabbitmq.client.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 高可用RabbitMQ管理器
 * 支持连接池、故障转移、重试机制、消息确认
 */
public class RabbitMQManager implements AutoCloseable {
    private static final Logger logger = LoggerFactory.getLogger(RabbitMQManager.class);
    
    // 单例实例
    private static volatile RabbitMQManager instance;
    
    // 连接池配置
    private static final int DEFAULT_POOL_SIZE = 10;
    private static final int DEFAULT_CONNECTION_TIMEOUT = 5000;
    // private static final int DEFAULT_CHANNEL_TIMEOUT = 3000;
    private static final int DEFAULT_HEARTBEAT = 60;
    
    // 重试配置
    private static final int DEFAULT_MAX_RETRY_ATTEMPTS = 3;
    private static final long DEFAULT_RETRY_DELAY_MS = 1000;
    private static final long DEFAULT_MAX_RETRY_DELAY_MS = 30000;
    
    // 连接池
    private final ConnectionPool connectionPool;
    private final List<String> brokerUrls;
    private final AtomicReference<Connection> currentConnection;
    private final AtomicInteger currentBrokerIndex;
    
    // 重试配置
    private final int maxRetryAttempts;
    private final long retryDelayMs;
    private final long maxRetryDelayMs;
    
    // 线程池
    private final ExecutorService executorService;
    
    public RabbitMQManager(List<String> brokerUrls) {
        this(brokerUrls, DEFAULT_POOL_SIZE, DEFAULT_MAX_RETRY_ATTEMPTS, 
             DEFAULT_RETRY_DELAY_MS, DEFAULT_MAX_RETRY_DELAY_MS);
    }
    
    public RabbitMQManager(List<String> brokerUrls, int poolSize, int maxRetryAttempts, 
                          long retryDelayMs, long maxRetryDelayMs) {
        this.brokerUrls = brokerUrls;
        this.currentConnection = new AtomicReference<>();
        this.currentBrokerIndex = new AtomicInteger(0);
        this.maxRetryAttempts = maxRetryAttempts;
        this.retryDelayMs = retryDelayMs;
        this.maxRetryDelayMs = maxRetryDelayMs;
        
        // 初始化连接池
        this.connectionPool = new ConnectionPool(poolSize);
        
        // 初始化线程池
        this.executorService = Executors.newFixedThreadPool(poolSize, 
            r -> new Thread(r, "rabbitmq-manager-" + System.currentTimeMillis()));
        
        // 建立初始连接
        establishConnection();
        
        logger.info("RabbitMQ管理器初始化完成，连接池大小: {}, 重试次数: {}", poolSize, maxRetryAttempts);
    }
    
    /**
     * 建立连接
     */
    private void establishConnection() {
        for (int attempt = 0; attempt < brokerUrls.size(); attempt++) {
            int index = currentBrokerIndex.getAndIncrement() % brokerUrls.size();
            String brokerUrl = brokerUrls.get(index);
            
            try {
                Connection connection = createConnection(brokerUrl);
                if (connection != null && connection.isOpen()) {
                    currentConnection.set(connection);
                    logger.info("成功连接到RabbitMQ: {}", brokerUrl);
                    return;
                }
            } catch (Exception e) {
                logger.warn("连接RabbitMQ失败: {} - {}", brokerUrl, e.getMessage());
            }
        }
        
        throw new RuntimeException("无法连接到任何RabbitMQ服务器");
    }
    
    /**
     * 获取单例实例（双重检查锁定）
     *
     * @param brokerUrls RabbitMQ服务器URL列表
     * @return RabbitMQManager单例实例
     */
    public static RabbitMQManager getInstance(List<String> brokerUrls) {
        if (instance == null) {
            synchronized (RabbitMQManager.class) {
                if (instance == null) {
                    instance = new RabbitMQManager(brokerUrls);
                }
            }
        }
        return instance;
    }

    /**
     * 获取单例实例（双重检查锁定）
     *
     * @param brokerUrls RabbitMQ服务器URL列表
     * @param poolSize 连接池大小
     * @param maxRetryAttempts 最大重试次数
     * @param retryDelayMs 重试延迟毫秒数
     * @param maxRetryDelayMs 最大重试延迟毫秒数
     * @return RabbitMQManager单例实例
     */
    public static RabbitMQManager getInstance(List<String> brokerUrls, int poolSize, int maxRetryAttempts,
                                             long retryDelayMs, long maxRetryDelayMs) {
        if (instance == null) {
            synchronized (RabbitMQManager.class) {
                if (instance == null) {
                    instance = new RabbitMQManager(brokerUrls, poolSize, maxRetryAttempts, retryDelayMs, maxRetryDelayMs);
                }
            }
        }
        return instance;
    }

    /**
     * 获取已存在的实例
     *
     * @return RabbitMQManager实例，如果尚未创建则返回null
     */
    public static RabbitMQManager getInstance() {
        return instance;
    }

    /**
     * 创建连接
     */
    private Connection createConnection(String brokerUrl) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        
        // 解析连接URL
        parseConnectionUrl(factory, brokerUrl);
        
        // 设置连接参数
        factory.setConnectionTimeout(DEFAULT_CONNECTION_TIMEOUT);
        factory.setRequestedHeartbeat(DEFAULT_HEARTBEAT);
        factory.setAutomaticRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(10000);
        
        return factory.newConnection(executorService);
    }
    
    /**
     * 解析连接URL
     */
    private void parseConnectionUrl(ConnectionFactory factory, String url) {
        // 格式: amqp://username:password@host:port/virtualHost
        if (url.startsWith("amqp://")) {
            String[] parts = url.substring(7).split("@");
            if (parts.length == 2) {
                String[] credentials = parts[0].split(":");
                String[] hostPort = parts[1].split("/");
                
                if (credentials.length == 2) {
                    factory.setUsername(credentials[0]);
                    factory.setPassword(credentials[1]);
                }
                
                if (hostPort.length >= 1) {
                    String[] hostPortParts = hostPort[0].split(":");
                    factory.setHost(hostPortParts[0]);
                    if (hostPortParts.length > 1) {
                        factory.setPort(Integer.parseInt(hostPortParts[1]));
                    }
                }
                
                if (hostPort.length > 1) {
                    factory.setVirtualHost(hostPort[1]);
                }
            }
        }
    }
    
    /**
     * 获取连接
     */
    public Connection getConnection() {
        Connection connection = currentConnection.get();
        if (connection == null || !connection.isOpen()) {
            synchronized (this) {
                connection = currentConnection.get();
                if (connection == null || !connection.isOpen()) {
                    establishConnection();
                    connection = currentConnection.get();
                }
            }
        }
        return connection;
    }
    
    /**
     * 获取通道
     */
    public Channel getChannel() throws IOException {
        return getConnection().createChannel();
    }
    
    /**
     * 获取自动关闭的通道
     */
    public AutoCloseableChannel getChannelAutoClose() throws IOException {
        return new AutoCloseableChannel(getChannel());
    }

    /**
     * 发送消息
     */
    // public void sendMessage(String queue, String message) {
    //     executeWithRetry(() -> {
    //         try (AutoCloseableChannel channel = getChannelAutoClose()) {
    //             channel.getChannel().basicPublish("", queue, null, message.getBytes());
    //         }
    //     });
    // }
    
    /**
     * 发送消息（带重试）
     */
    public void publishMessage(String exchange, String routingKey, byte[] message) {
        publishMessage(exchange, routingKey, message, null);
    }
    
    /**
     * 发送消息（带重试和属性）
     */
    public void publishMessage(String exchange, String routingKey, byte[] message, AMQP.BasicProperties properties) {
        executeWithRetry(() -> {
            try (AutoCloseableChannel channel = getChannelAutoClose()) {
                channel.getChannel().basicPublish(exchange, routingKey, properties, message);
                logger.debug("消息发送成功: exchange={}, routingKey={}, messageSize={}", 
                    exchange, routingKey, message.length);
            }
            return null;
        });
    }
    
    /**
     * 发送消息（带确认）
     */
    public boolean publishMessageWithConfirm(String exchange, String routingKey, byte[] message, 
                                           long timeoutMs) {
        return executeWithRetry(() -> {
            try (AutoCloseableChannel channel = getChannelAutoClose()) {
                Channel ch = channel.getChannel();
                ch.confirmSelect();
                
                ch.basicPublish(exchange, routingKey, null, message);
                
                if (ch.waitForConfirms(timeoutMs)) {
                    logger.debug("消息确认发送成功: exchange={}, routingKey={}", exchange, routingKey);
                    return true;
                } else {
                    logger.warn("消息发送超时: exchange={}, routingKey={}", exchange, routingKey);
                    return false;
                }
            }
        });
    }
    
    /**
     * 消费消息
     */
    public void consumeMessages(String queue, MessageConsumer consumer) {
        executeWithRetry(() -> {
            try (AutoCloseableChannel channel = getChannelAutoClose()) {
                Channel ch = channel.getChannel();
                
                // 设置QoS
                ch.basicQos(1);
                
                // 开始消费
                String consumerTag = ch.basicConsume(queue, false, new DefaultConsumer(ch) {
                    @Override
                    public void handleDelivery(String consumerTag, Envelope envelope,
                                             AMQP.BasicProperties properties, byte[] body) throws IOException {
                        try {
                            boolean success = consumer.consume(body, properties);
                            if (success) {
                                ch.basicAck(envelope.getDeliveryTag(), false);
                            } else {
                                ch.basicNack(envelope.getDeliveryTag(), false, true);
                            }
                        } catch (Exception e) {
                            logger.error("消息处理失败: {}", e.getMessage(), e);
                            ch.basicNack(envelope.getDeliveryTag(), false, true);
                        }
                    }
                });
                
                logger.info("开始消费队列: {}, consumerTag: {}", queue, consumerTag);
                return consumerTag;
            }
        });
    }
    
    /**
     * 声明队列
     */
    public void declareQueue(String queueName, boolean durable, boolean exclusive, boolean autoDelete) {
        executeWithRetry(() -> {
            try (AutoCloseableChannel channel = getChannelAutoClose()) {
                channel.getChannel().queueDeclare(queueName, durable, exclusive, autoDelete, null);
                logger.info("队列声明成功: {}", queueName);
                return null;
            }
        });
    }
    
    /**
     * 声明交换机
     */
    public void declareExchange(String exchangeName, String type, boolean durable) {
        executeWithRetry(() -> {
            try (AutoCloseableChannel channel = getChannelAutoClose()) {
                channel.getChannel().exchangeDeclare(exchangeName, type, durable);
                logger.info("交换机声明成功: {} ({})", exchangeName, type);
                return null;
            }
        });
    }
    
    /**
     * 绑定队列到交换机
     */
    public void bindQueue(String queueName, String exchangeName, String routingKey) {
        executeWithRetry(() -> {
            try (AutoCloseableChannel channel = getChannelAutoClose()) {
                channel.getChannel().queueBind(queueName, exchangeName, routingKey);
                logger.info("队列绑定成功: {} -> {} ({})", queueName, exchangeName, routingKey);
                return null;
            }
        });
    }
    
    /**
     * 带重试的执行
     */
    private <T> T executeWithRetry(Callable<T> operation) {
        Exception lastException = null;
        
        for (int attempt = 0; attempt <= maxRetryAttempts; attempt++) {
            try {
                return operation.call();
            } catch (Exception e) {
                lastException = e;
                logger.warn("操作失败，尝试次数: {}/{}, 错误: {}", 
                    attempt + 1, maxRetryAttempts + 1, e.getMessage());
                
                if (attempt < maxRetryAttempts) {
                    // 指数退避
                    long delay = Math.min(retryDelayMs * (1L << attempt), maxRetryDelayMs);
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("操作被中断", ie);
                    }
                    
                    // 尝试重新连接
                    if (e instanceof IOException || e instanceof TimeoutException) {
                        try {
                            establishConnection();
                        } catch (Exception re) {
                            logger.warn("重新连接失败: {}", re.getMessage());
                        }
                    }
                }
            }
        }
        
        throw new RuntimeException("操作失败，已重试 " + (maxRetryAttempts + 1) + " 次", lastException);
    }
    
    /**
     * 检查连接状态
     */
    public boolean isConnected() {
        Connection connection = currentConnection.get();
        return connection != null && connection.isOpen();
    }
    
    /**
     * 获取连接统计信息
     */
    public ConnectionStats getConnectionStats() {
        return connectionPool.getStats();
    }
    
    @Override
    public void close() {
        try {
            // 关闭连接池
            connectionPool.close();
            
            // 关闭当前连接
            Connection connection = currentConnection.get();
            if (connection != null && connection.isOpen()) {
                connection.close();
            }
            
            // 关闭线程池
            executorService.shutdown();
            if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
            
            logger.info("RabbitMQ管理器已关闭");
        } catch (Exception e) {
            logger.error("关闭RabbitMQ管理器时出错: {}", e.getMessage(), e);
        }
    }
    
    /**
     * 消息消费者接口
     */
    public interface MessageConsumer {
        /**
         * 消费消息
         * @param body 消息体
         * @param properties 消息属性
         * @return 是否处理成功
         */
        boolean consume(byte[] body, AMQP.BasicProperties properties);
    }
    
    /**
     * 自动关闭的通道包装类
     */
    public static class AutoCloseableChannel implements AutoCloseable {
        private final Channel channel;
        
        public AutoCloseableChannel(Channel channel) {
            this.channel = channel;
        }
        
        public Channel getChannel() {
            return channel;
        }
        
        @Override
        public void close() {
            if (channel != null && channel.isOpen()) {
                try {
                    channel.close();
                } catch (Exception e) {
                    logger.warn("关闭通道时出错: {}", e.getMessage());
                }
            }
        }
    }
    
    /**
     * 连接池
     */
    private static class ConnectionPool {
        private final int poolSize;
        private final BlockingQueue<Connection> connections;
        private final AtomicInteger createdConnections;
        private final AtomicInteger activeConnections;
        
        public ConnectionPool(int poolSize) {
            this.poolSize = poolSize;
            this.connections = new LinkedBlockingQueue<>(poolSize);
            this.createdConnections = new AtomicInteger(0);
            this.activeConnections = new AtomicInteger(0);
        }
        
        public Connection getConnection() {
            Connection connection = connections.poll();
            if (connection != null && connection.isOpen()) {
                activeConnections.incrementAndGet();
                return connection;
            }
            return null;
        }
        
        public void returnConnection(Connection connection) {
            if (connection != null && connection.isOpen() && connections.size() < poolSize) {
                connections.offer(connection);
                activeConnections.decrementAndGet();
            }
        }
        
        public ConnectionStats getStats() {
            return new ConnectionStats(
                createdConnections.get(),
                activeConnections.get(),
                connections.size(),
                poolSize
            );
        }
        
        public void close() {
            Connection connection;
            while ((connection = connections.poll()) != null) {
                try {
                    if (connection.isOpen()) {
                        connection.close();
                    }
                } catch (Exception e) {
                    logger.warn("关闭连接时出错: {}", e.getMessage());
                }
            }
        }
    }
    
    /**
     * 连接统计信息
     */
    public static class ConnectionStats {
        private final int totalCreated;
        private final int activeConnections;
        private final int idleConnections;
        private final int maxPoolSize;
        
        public ConnectionStats(int totalCreated, int activeConnections, int idleConnections, int maxPoolSize) {
            this.totalCreated = totalCreated;
            this.activeConnections = activeConnections;
            this.idleConnections = idleConnections;
            this.maxPoolSize = maxPoolSize;
        }
        
        public int getTotalCreated() { return totalCreated; }
        public int getActiveConnections() { return activeConnections; }
        public int getIdleConnections() { return idleConnections; }
        public int getMaxPoolSize() { return maxPoolSize; }
        
        @Override
        public String toString() {
            return String.format("ConnectionStats{totalCreated=%d, active=%d, idle=%d, maxPool=%d}", 
                totalCreated, activeConnections, idleConnections, maxPoolSize);
        }
    }
} 