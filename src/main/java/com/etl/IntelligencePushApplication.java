package com.etl;

import java.util.List;
import java.util.Map;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.concurrent.ExecutorService;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import java.util.concurrent.TimeUnit;
import org.apache.flink.streaming.connectors.rabbitmq.RMQSource;
import org.apache.flink.streaming.connectors.rabbitmq.common.RMQConnectionConfig;
import org.hibernate.Session;
import org.hibernate.Transaction;
import org.hibernate.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.etl.util.RabbitMQManager;
import com.etl.util.RedisMasterSlavePool;
import com.etl.util.UnifiedDatabaseManager;
import com.etl.util.StringUtil;
import com.etl.util.ExceptionHandler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.f4b6a3.uuid.UuidCreator;

import com.etl.config.Settings;
import com.etl.model.AccountModel;
import com.etl.model.EntityDataSource;
import com.etl.model.EntityIntelligenceModel;
import com.etl.model.EntityModel;
import com.etl.model.EntityTagModel;
import com.etl.model.IntelligenceModel;
import com.etl.model.SubsetIntelligenceModel;
import com.etl.model.SubsetModel;
import com.etl.model.TagIntelligenceModel;
import com.etl.model.TagModel;


public class IntelligencePushApplication {
    
    private static final Logger logger = LoggerFactory.getLogger(IntelligencePushApplication.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();


    public static void main(String[] args) {
        /// ========== 全局资源初始化 (单例) ==========
        Settings settings = Settings.getInstance();
        String rabbitmqConfig = settings.getRabbitmqConfig();
        // 解析连接URL，支持多个broker
        List<String> brokerUrls = Arrays.asList(rabbitmqConfig);
        RabbitMQManager rabbitMQManager = RabbitMQManager.getInstance(brokerUrls);
        ExceptionHandler exceptionHandler = ExceptionHandler.getInstance();
        exceptionHandler.initializeErrorQueue(rabbitMQManager);
        // ========== 全局资源初始化结束 ==========

        try {
            // 1. 创建执行环境
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            
            // 设置本地执行模式，避免资源分配问题
            env.setParallelism(1); // 设置并行度为1
            // 设置缓冲区超时
            env.setBufferTimeout(100); // 100毫秒
            // 设置重启策略
            env.setRestartStrategy(RestartStrategies.fixedDelayRestart(5, Time.seconds(20)));
                    

            // 从现有的RabbitMQ配置中解析连接信息
            String host = "192.168.10.14";
            int port = 5672;
            String username = "biteagle";
            String password = "H8r7!zWqLp9Xv2";
            String virtualHost = "/";

            RMQConnectionConfig connectionConfig = new RMQConnectionConfig.Builder()
                .setHost(host)
                .setPort(port)
                .setUserName(username)
                .setPassword(password)
                .setVirtualHost(virtualHost)
                .setConnectionTimeout(60000)    // 连接超时 60秒
                .setNetworkRecoveryInterval(10000) // 网络恢复间隔 10秒
                .setAutomaticRecovery(true)     // 自动恢复
                .build();

            // 3. 创建 RabbitMQ 消费者
            String inputQueue = "dogex-intelligence-analyzed"; // 可以从环境变量或配置文件读取
            RMQSource<String> rmqSource = new RMQSource<>(
                connectionConfig,
                inputQueue,
                true, // 使用相关性ID
                new SimpleStringSchema()
            );
            // 4. 创建数据流
            DataStream<String> inputStream = env.addSource(rmqSource);

            // 4.1 过滤无效数据
            DataStream<String> filteredStream = inputStream.filter(new FilterFunction<String>() {
                @Override
                public boolean filter(String value) throws Exception {
                    return value != null && !value.isEmpty();
                }
            });

            // 5. 解析 JSON 数据
            // 解析JSON字符串为Map
            DataStream<Map<String, Object>> parsedDs = filteredStream
                .map(new org.apache.flink.api.common.functions.MapFunction<String, Map<String, Object>>() {
                    @Override
                    public Map<String, Object> map(String jsonStr) throws Exception {
                        try {
                            @SuppressWarnings("unchecked")
                            Map<String, Object> result = objectMapper.readValue(jsonStr, Map.class);
                            return result;
                        } catch (Exception e) {
                            logger.error("JSON解析失败: {}", jsonStr, e);
                            ExceptionHandler.getInstance().handleException(e, "json_parsing", jsonStr);
                            return null;
                            
                        }
                    }
                })
                .filter(new org.apache.flink.api.common.functions.FilterFunction<Map<String, Object>>() {
                    @Override
                    public boolean filter(Map<String, Object> value) throws Exception {
                        return value != null;
                    }
                });
                

            // 6. 处理数据：入库
            DataStream<Map<String, Object>> resultStream = AsyncDataStream.unorderedWait(
                parsedDs,
                new IntelligencePushAsyncFunction(),
                1000,
                TimeUnit.MILLISECONDS,
                2
            );

            resultStream.print();

            // 执行任务
            env.execute("Intelligence Push ETL Pipeline");

        } catch (Exception e) {
            logger.error("执行任务时发生错误: {}", e.getMessage(), e);
            ExceptionHandler.getInstance().handleException(e, "main_execution", null, "主程序执行失败");
            System.err.println("执行任务时发生错误: " + e.getMessage());
            e.printStackTrace();
        } finally {
            // ========== 全局资源清理 ==========
            try {
                logger.info("正在关闭所有组件...");
                // if (rabbitMQManager != null) {
                //     rabbitMQManager.close();
                // }
                logger.info("所有组件已关闭");
            } catch (Exception e) {
                logger.error("关闭组件时发生错误", e);
            }
        }
    }

    /**
     * 情报入库，使用AsyncFunction
     */
    private static class IntelligencePushAsyncFunction extends RichAsyncFunction<Map<String, Object>, Map<String, Object>> {
        private static final Logger logger = LoggerFactory.getLogger(IntelligencePushAsyncFunction.class);
        private static final ObjectMapper objectMapper = new ObjectMapper();
        private transient UnifiedDatabaseManager databaseManager;
        private transient ExecutorService executorService;
        private transient RedisMasterSlavePool redisPool;
        private transient ExceptionHandler exceptionHandler;
        private transient Settings settings;
        private transient RabbitMQManager rabbitmqClient;

        // 内存管理配置 - 增加线程池大小
        private static final int THREAD_POOL_SIZE = 20; // 增加到20个线程
        private static final int ASYNC_TIMEOUT_MS = 15000; // 异步超时时间
        // 资源清理配置
        private static final int SHUTDOWN_TIMEOUT_SECONDS = 30;
        private static final int FORCE_SHUTDOWN_TIMEOUT_SECONDS = 30;

        public IntelligencePushAsyncFunction() {
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);

            this.databaseManager = UnifiedDatabaseManager.getInstance();
            this.settings = Settings.getInstance();
            this.exceptionHandler = ExceptionHandler.getInstance();
            
            String masterHost = this.settings.getRedisMasterHost();
            int masterPort = this.settings.getRedisMasterPort();
            List<String> slaveHosts = this.settings.getRedisSlaveHosts();
            int db = this.settings.getRedisDb();
            String password = this.settings.getRedisPassword();
            this.redisPool = RedisMasterSlavePool.getInstance(masterHost, masterPort, slaveHosts, db, password);
            // String rabbitmqConfig = settings.getRabbitmqConfig();
            // 解析连接URL，支持多个broker
            // List<String> brokerUrls = Arrays.asList(rabbitmqConfig);
            this.rabbitmqClient = RabbitMQManager.getInstance();
            // 创建线程池用于异步操作 - 使用自定义线程工厂
            this.executorService = Executors.newFixedThreadPool(THREAD_POOL_SIZE, 
                new ThreadFactory() {
                    private final AtomicInteger threadNumber = new AtomicInteger(1);
                    @Override
                    public Thread newThread(Runnable r) {
                        Thread t = new Thread(r, "IntelligencePushAsyncFunction-" + threadNumber.getAndIncrement());
                        t.setDaemon(false); // 设置为非守护线程
                        return t;
                    }
                });
        }
        
        @Override
        public void close() throws Exception {
            logger.info("开始关闭IntelligencePushAsyncFunction资源");
            super.close();
            
            if (this.executorService != null && !this.executorService.isShutdown()) {
                try {
                    this.executorService.shutdown();
                    logger.info("线程池开始关闭，等待现有任务完成...");
                    
                    if (!this.executorService.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                        logger.warn("IntelligencePushAsyncFunction 线程池优雅关闭超时，正在强制关闭...");
                        List<Runnable> droppedTasks = this.executorService.shutdownNow();
                        logger.warn("强制关闭线程池，丢弃了 {} 个未完成的任务", droppedTasks.size());
                        
                        if (!this.executorService.awaitTermination(FORCE_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                            logger.error("IntelligencePushAsyncFunction 线程池无法完全关闭");
                        }
                    } else {
                        logger.info("线程池已优雅关闭");
                    }
                } catch (InterruptedException e) {
                    logger.warn("关闭IntelligencePushAsyncFunction线程池时被中断");
                    Thread.currentThread().interrupt();
                    this.executorService.shutdownNow();
                } finally {
                    this.executorService = null;
                }
            }

            // 清理其他资源引用
            this.databaseManager = null;
            this.redisPool = null;
            this.exceptionHandler = null;
            this.settings = null;
            this.rabbitmqClient = null;
            logger.info("IntelligencePushAsyncFunction 资源已清理");
        }

        /**
         * 获取当前UTC时间
         */
        public static LocalDateTime getUtc() {
            return LocalDateTime.now(ZoneOffset.UTC);
        }

        /**
         * 毫秒时间戳转换为UTC时间
         */
        public static LocalDateTime timestampMsToUtc(long ms) {
            return LocalDateTime.ofInstant(Instant.ofEpochMilli(ms), ZoneOffset.UTC);
        }

        /**
         * 创建EntityModel
         */
        public static EntityModel createEntity(String entityName, String entityType, String entitySubtype, String version) {
            EntityModel newEntity = new EntityModel();
            newEntity.setId(UuidCreator.getTimeOrderedEpoch().toString());
            newEntity.setSlug(StringUtil.createSlug(entityName));
            newEntity.setName(entityName);
            newEntity.setType(entityType);
            newEntity.setSubtype(entitySubtype);
            newEntity.setCreatedAt(getUtc());
            newEntity.setUpdatedAt(getUtc());
            newEntity.setIsDeleted(false);
            newEntity.setIsVisible(true);
            newEntity.setSource("entity_extraction");
            newEntity.setVersion(version);
            return newEntity;
        }

        /**
         * 创建tag
         */
        public static TagModel createTag(String entitySlug) {
            TagModel newTag = new TagModel();
            newTag.setId(UuidCreator.getTimeOrderedEpoch().toString());
            newTag.setSlug(entitySlug);
            newTag.setCreatedAt(getUtc());
            newTag.setUpdatedAt(getUtc());
            newTag.setIsDeleted(false);
            newTag.setIsVisible(true);
            return newTag;
        }

        /**
         * 创建EntityTagModel
         */
        public EntityTagModel createEntityTag(String entitySlug, String tagSlug) {
            EntityTagModel newEntityTag = new EntityTagModel();
            newEntityTag.setId(UuidCreator.getTimeOrderedEpoch().toString());
            newEntityTag.setEntityId(entitySlug);
            newEntityTag.setTagId(tagSlug);
            logger.error("959595959595959595959595959595959595959");
            newEntityTag.setCreatedAt(getUtc());
            newEntityTag.setUpdatedAt(getUtc());
            newEntityTag.setIsDeleted(false);
            return newEntityTag;
        }

        @Override
        public void asyncInvoke(Map<String, Object> input, ResultFuture<Map<String, Object>> resultFuture) {
            try {
                
                // 数据验证
                if (input.get("type") == null) {
                    throw new IllegalArgumentException("缺少必需的字段: type");
                }
                if (input.get("analyzed") == null) {
                    throw new IllegalArgumentException("缺少必需的字段: analyzed");
                }
                if (input.get("data") == null) {
                    throw new IllegalArgumentException("缺少必需的字段: data");
                }

                Map<String, Object> intelligenceData = new HashMap<>();
                intelligenceData.put("type", input.get("type"));
                intelligenceData.put("subtype", input.get("subtype"));

                Map<String, Object> analyzedSchemas = (Map<String, Object>) input.get("analyzed");
                intelligenceData.put("score", analyzedSchemas.get("score"));
                intelligenceData.put("analyzed", analyzedSchemas.get("analyzed"));
                intelligenceData.put("is_valuable", analyzedSchemas.get("is_valuable"));

                Map<String, Object> intelligenceDataSchemas = (Map<String, Object>) input.get("data");
                
                intelligenceData.put("id", input.get("id"));// 直接就是String
                intelligenceData.put("created_at", getUtc());
                intelligenceData.put("updated_at", getUtc());
                intelligenceData.put("is_deleted", false);
                intelligenceData.put("is_visible", true);
                intelligenceData.put("is_published", true);

                // 合并实体标签和原始标签
                List<Map<String, Object>> entities = (List<Map<String, Object>>) analyzedSchemas.get("entities");

                List<String> intelligenceTags = new ArrayList<>();
                for (Map<String, Object> entity : entities) {
                    String name = (String) entity.get("name");
                    String type = (String) entity.get("type");
                    if (name != null && !"address".equals(type)) {// 排除地址类型，不入库
                        intelligenceTags.add(name);
                    }
                }
                List<String> tags = (List<String>) intelligenceDataSchemas.get("tags");
                if (tags == null) {
                    tags = new ArrayList<>();
                }
                intelligenceTags.addAll(tags); // 合并原始标签
                intelligenceData.put("tags", new ArrayList<>(new HashSet<>(intelligenceTags)));

                intelligenceData.put("source_id", intelligenceDataSchemas.get("source_id"));// 直接就是String
                intelligenceData.put("published_at", timestampMsToUtc(((Number) intelligenceDataSchemas.get("published_at")).longValue()));
                intelligenceData.put("title", intelligenceDataSchemas.get("title"));
                intelligenceData.put("abstract", intelligenceDataSchemas.get("abstract"));
                intelligenceData.put("content", intelligenceDataSchemas.get("content")); 
                intelligenceData.put("extra_datas", new HashMap<String, Object>());

                try{
                    // 入库
                    intelligenceData.put("medias", intelligenceDataSchemas.get("medias"));
                } catch (Exception e) {
                    intelligenceData.put("medias", null);
                }
                intelligenceData.put("source_url", intelligenceDataSchemas.get("source_url"));

                List<Map<String, Object>> pushEntities = new ArrayList<>();
                
                Session session = this.databaseManager.getSessionAutoClose("intelligence_db").getSession();
                Transaction transaction = null;
                try{
                    // 事务
                    transaction = session.beginTransaction();

                    if (transaction != null && !transaction.isActive()) {
                        transaction.begin();
                    }
                    String type = (String) intelligenceData.get("type");
                    String subtype = (String) intelligenceData.get("subtype");

                    // 根据类型处理额外数据
                    if ("news".equals(type)) {
                        intelligenceData.put("extra_datas", intelligenceDataSchemas.get("extra_datas"));
                    } else if ("announcement".equals(type)) {
                        String title;
                        try {
                            title = (String) intelligenceData.get("title");
                        } catch (Exception e) {
                            title = null;
                        }
                        if (title == null || title.isEmpty()) {
                            String abstractText;
                            try{
                                abstractText = (String) intelligenceData.get("abstract");
                            } catch (Exception e) {
                                abstractText = null;
                            }  
                            if (abstractText != null && !abstractText.isEmpty()) {
                                intelligenceData.put("title", abstractText);
                            } else {
                                String content = (String) intelligenceData.get("content");
                                intelligenceData.put("title", StringUtil.splitSentencesToTitle(content, 1));
                            }
                        }
                        intelligenceData.put("extra_datas", intelligenceDataSchemas.get("extra_datas"));
                    } else if ("twitter".equals(type)) {
                        if ("change".equals(subtype)) {
                            Map<String, Object> extraDatas = new HashMap<>();
                            extraDatas.put("actions", intelligenceDataSchemas.get("actions"));
                            extraDatas.put("new_data", intelligenceDataSchemas.get("new_data"));
                            extraDatas.put("old_data", intelligenceDataSchemas.get("old_data"));
                            intelligenceData.put("extra_datas", extraDatas);
                        } else if ("tweet".equals(subtype)) {
                            Map<String, Object> extraDatas = new HashMap<>();
                            extraDatas.put("article", intelligenceDataSchemas.get("article"));
                            extraDatas.put("quote", intelligenceDataSchemas.getOrDefault("quote", new HashMap<>()));
                            extraDatas.put("repost", intelligenceDataSchemas.getOrDefault("repost", new HashMap<>()));
                            extraDatas.put("threads", intelligenceDataSchemas.getOrDefault("threads", new ArrayList<>()));
                            extraDatas.put("outside_data", intelligenceDataSchemas.getOrDefault("outside_data", new HashMap<>()));
                            extraDatas.put("urls", intelligenceDataSchemas.getOrDefault("urls", new ArrayList<>()));
                            extraDatas.put("user_mentions", intelligenceDataSchemas.getOrDefault("user_mentions", new ArrayList<>()));
                            intelligenceData.put("extra_datas", extraDatas);
                        } else if ("comment".equals(subtype)) {
                            Map<String, Object> extraDatas = new HashMap<>();
                            extraDatas.put("article", intelligenceDataSchemas.get("article"));
                            extraDatas.put("comments", intelligenceDataSchemas.getOrDefault("comments", new ArrayList<>()));
                            extraDatas.put("threads", intelligenceDataSchemas.getOrDefault("threads", new ArrayList<>()));
                            extraDatas.put("outside_data", intelligenceDataSchemas.getOrDefault("outside_data", new HashMap<>()));
                            extraDatas.put("urls", intelligenceDataSchemas.getOrDefault("urls", new ArrayList<>()));
                            intelligenceData.put("extra_datas", extraDatas);
                            extraDatas.put("user_mentions", intelligenceDataSchemas.getOrDefault("user_mentions", new ArrayList<>()));
                        }
                    }

                    // 清理空值
                    Map<String, Object> clearIntelligenceData = StringUtil.removeEmptyValues(intelligenceData);

                    // 创建情报模型并保存
                    IntelligenceModel intelligenceModel = new IntelligenceModel();
                    intelligenceModel.setId((String) clearIntelligenceData.get("id"));// check
                    intelligenceModel.setCreatedAt((LocalDateTime) clearIntelligenceData.get("created_at"));
                    intelligenceModel.setUpdatedAt((LocalDateTime) clearIntelligenceData.get("updated_at"));
                    intelligenceModel.setIsDeleted((Boolean) clearIntelligenceData.get("is_deleted"));
                    intelligenceModel.setIsVisible((Boolean) clearIntelligenceData.get("is_visible"));
                    intelligenceModel.setIsValuable((Boolean) clearIntelligenceData.get("is_valuable"));
                    intelligenceModel.setSourceId((String) clearIntelligenceData.get("source_id"));
                    intelligenceModel.setSourceUrl((String) clearIntelligenceData.get("source_url"));
                    intelligenceModel.setType((String) clearIntelligenceData.get("type"));
                    intelligenceModel.setSubtype((String) clearIntelligenceData.get("subtype"));
                    intelligenceModel.setTitle((String) clearIntelligenceData.get("title"));
                    intelligenceModel.setContent((String) clearIntelligenceData.get("content"));
                    intelligenceModel.setAbstractContent((String) clearIntelligenceData.get("abstract"));
                    intelligenceModel.setTags((List<String>) clearIntelligenceData.get("tags"));
                    intelligenceModel.setExtraDatas((Map<String, Object>) clearIntelligenceData.get("extra_datas"));
                    intelligenceModel.setMedias((List<Map<String, Object>>) clearIntelligenceData.get("medias"));
                    intelligenceModel.setScore((Double) clearIntelligenceData.get("score"));
                    intelligenceModel.setAnalyzed((Map<String, Object>) clearIntelligenceData.get("analyzed"));
                    intelligenceModel.setPublishedAt((LocalDateTime) clearIntelligenceData.get("published_at"));

                    session.save(intelligenceModel);

                    // 处理情报跟作者的关系
                    if ("twitter".equals(type)) {
                        AccountModel accountModel = null;
                        // 通过找account的id，然后关联到情报库，再获得实体id
                        Session twitterSession = this.databaseManager.getSessionAutoClose("twitter_db").getSession();
                        Transaction twitterTransient = twitterSession.getTransaction();
                        if (twitterTransient != null && !twitterTransient.isActive()) {
                            twitterTransient.begin();
                        }
                        try {
                            Map<String, Object> senderInfo = (Map<String, Object>) intelligenceDataSchemas.get("sender_info");
                            Object twitterId = senderInfo.get("twitter_id");
                            try {
                                Object twitterIdObj = senderInfo.get("twitter_id");
                                if (twitterIdObj instanceof Number) {
                                    twitterId = ((Number) twitterIdObj).longValue();
                                } else if (twitterIdObj instanceof String) {
                                    twitterId = Long.parseLong((String) twitterIdObj);
                                }
                                
                            } catch (Exception e) {
                                logger.warn("解析twitter_id或screen_name失败: {}", senderInfo);
                            }
                            // 使用HQL查询
                            String hql = "FROM AccountModel WHERE twitterId = :twitterId";
                            Query<AccountModel> query = twitterSession.createQuery(hql, AccountModel.class);
                            query.setParameter("twitterId", twitterId);
                            // 只会找到一个结果，因为twitterId是唯一的
                            accountModel = query.uniqueResult();// 必定存在
                        } catch (Exception e) {
                            e.printStackTrace();
                            if (twitterTransient != null) {
                                twitterTransient.rollback();
                            }
                        } finally {
                            twitterSession.close();
                        }
                        
                        // 再根据结果查找对应的实体
                        String hql = "FROM EntityDataSource where accountId = :account";
                        Query<EntityDataSource> query = session.createQuery(hql, EntityDataSource.class);
                        query.setParameter("account", accountModel.getId().toString());
                        // 获取所有结果，并取第一个
                        EntityDataSource entityDataSource = query.uniqueResult();
                        if (entityDataSource != null) {
                            try {
                                // 创建实体情报关联
                                java.util.UUID uu_id = UuidCreator.getTimeOrderedEpoch();
                                logger.error("uu_id: {}", uu_id);
                                EntityIntelligenceModel entityIntelligence = new EntityIntelligenceModel();
                                entityIntelligence.setId(uu_id.toString());
                                entityIntelligence.setIntelligenceId((String) clearIntelligenceData.get("id"));
                                entityIntelligence.setType("author");
                                entityIntelligence.setEntityId(entityDataSource.getEntityId());
                                entityIntelligence.setCreatedAt(getUtc());
                                entityIntelligence.setUpdatedAt(getUtc());
                                entityIntelligence.setIsDeleted(false);
                                
                                session.save(entityIntelligence);
                            } catch (Exception e) {
                                if (transaction != null) {
                                    transaction.rollback();
                                }
                                throw new RuntimeException("保存作者实体关联失败: " + e.getMessage(), e);
                            }
                        }
                    } else {
                        // 处理其他类型的作者实体关联
                        Query<EntityModel> entityQuery = session.createQuery(
                            "FROM EntityModel WHERE slug = :slug", EntityModel.class);
                        entityQuery.setParameter("slug", subtype);
                        EntityModel entity = entityQuery.uniqueResult();
                        logger.error("query: {}", entityQuery);
                        if (entity != null) {
                            try {
                                java.util.UUID uu_id = UuidCreator.getTimeOrderedEpoch();
                                EntityIntelligenceModel entityIntelligence = new EntityIntelligenceModel();
                                entityIntelligence.setId(uu_id.toString());
                                entityIntelligence.setIntelligenceId((String) clearIntelligenceData.get("id"));
                                entityIntelligence.setType("author");
                                entityIntelligence.setEntityId(entity.getId().toString());
                                entityIntelligence.setCreatedAt(getUtc());
                                entityIntelligence.setUpdatedAt(getUtc());
                                entityIntelligence.setIsDeleted(false);
                                
                                session.save(entityIntelligence);
                            } catch (Exception e) {
                                if (transaction != null) {
                                    transaction.rollback();
                                }
                                throw new RuntimeException("保存作者实体关联失败: " + e.getMessage(), e);
                            }
                        }
                    }

                    // 处理实体标签关联，没有就要创建
                    for (Map<String, Object> entity : entities) {
                        String entityType = (String) entity.get("type");
                        String entityName = (String) entity.get("name");
                        String entityId = (String) entity.get("id");
                        
                        if (entityName == null || "address".equals(entityType) || "".equals(entityId)) {
                            // 需要过滤entityName为纯空格的情况
                            if (entityName != null && entityName.trim().isEmpty()) {
                                continue;
                            }
                            continue;
                        }

                        // 处理不同类型的实体
                        if ("token".equals(entityType)) {
                            // 查询实体是否存在
                            Query<EntityModel> entityQuery = session.createQuery(
                                "SELECT e FROM EntityModel e " +
                                "JOIN EntityTagModel et ON e.id = et.entityId " +
                                "JOIN TagModel t ON et.tagId = t.id " +
                                "WHERE e.subtype = :subtype AND t.slug = :slug", EntityModel.class);
                            entityQuery.setParameter("subtype", entityType);
                            entityQuery.setParameter("slug", entityName);
                            EntityModel existingEntity = entityQuery.uniqueResult();

                            if (existingEntity != null) {
                                entityId = existingEntity.getId().toString();
                                entityName = existingEntity.getName();
                                pushEntities.add(existingEntity.toDict());
                                // 先查找tag————slug
                                Query<TagModel> tagQuery = session.createQuery(
                                    "FROM TagModel WHERE slug = :slug", TagModel.class);
                                tagQuery.setParameter("slug", entityName);
                                TagModel tagsql = tagQuery.uniqueResult();
                                if (tagsql != null) {
                                    // 查找是否有这个关系
                                    Query<EntityTagModel> entityTagQuery = session.createQuery( 
                                        "FROM EntityTagModel WHERE entityId = :entityId AND tagId = :tagId", EntityTagModel.class);
                                    entityTagQuery.setParameter("entityId", entityId);
                                    entityTagQuery.setParameter("tagId", tagsql.getId());
                                    EntityTagModel entityTagModel = entityTagQuery.uniqueResult();
                                    if (entityTagModel == null) {
                                        // 绑定tag
                                        entityTagModel = createEntityTag(entityId, tagsql.getId().toString());
                                        session.save(entityTagModel);
                                    }
                                }
                            } else {
                                // 创建新实体 TODO，需要绑定tag，并添加pushEntities
                                EntityModel entityModel = createEntity(entityName, "project", "token", (String)input.get("version"));
                                session.save(entityModel);
                                pushEntities.add(entityModel.toDict());
                                entityId = entityModel.getId().toString();
                                // 绑定token关系
                                EntityTagModel tokenRelationModel = createEntityTag(entityId, "0197a9f2-6c20-7789-afbd-3417ecacc0c5");
                                session.save(tokenRelationModel);
                            }
                        } else if ("project".equals(entityType) || "figure".equals(entityType)) {
                            if (entityId != null && !entityId.isEmpty() && entityId != "") {
                                Query<EntityModel> entityQuery = session.createQuery(
                                    "FROM EntityModel WHERE id = :id", EntityModel.class);
                                entityQuery.setParameter("id", entityId);
                                EntityModel existingEntity = entityQuery.uniqueResult();
                                
                                if (existingEntity != null) {// 有id必定存在，因为id是主键
                                    pushEntities.add(existingEntity.toDict());
                                }
                            } else {
                                String entitySlug = (String) entity.get("slug");
                                
                                // 通过标签查询实体
                                // Query<EntityModel> entityQuery = session.createQuery(
                                //     "FROM EntityModel e JOIN EntityTagModel et ON e.id = et.entityId " +
                                //     "JOIN TagModel t ON et.tagId = t.id " +
                                //     "WHERE t.slug = :slug", EntityModel.class);
                                // entityQuery.setParameter("slug", entityName);
                                // EntityModel existingEntity = entityQuery.uniqueResult();
                                
                                // if (existingEntity != null && entityType.equals(existingEntity.getType())) {
                                //     pushEntities.add(existingEntity.toDict());
                                // }

                                // 通过slug查询实体
                                try {
                                    Query<EntityModel> slugQuery = session.createQuery(
                                        "FROM EntityModel e JOIN EntityTagModel et ON e.id = et.entityId" +
                                        "JOIN TagModel t ON et.tagId = t.id " +
                                        "WHERE t.slug = :slug", EntityModel.class);
                                    slugQuery.setParameter("slug", StringUtil.createSlug(entitySlug));
                                    EntityModel slugEntity = slugQuery.uniqueResult();

                                    if (slugEntity != null) {
                                        entityId = slugEntity.getId().toString();
                                        pushEntities.add(slugEntity.toDict());
                                        // 先查找tag————slug
                                        Query<TagModel> tagQuery = session.createQuery(
                                            "FROM TagModel WHERE slug = :slug", TagModel.class);
                                        tagQuery.setParameter("slug", entityName);
                                        TagModel tagsql = tagQuery.uniqueResult();
                                        if (tagsql != null) {
                                            // 查找是否有这个关系
                                            Query<EntityTagModel> entityTagQuery = session.createQuery( 
                                                "FROM EntityTagModel WHERE entityId = :entityId AND tagId = :tagId", EntityTagModel.class);
                                            entityTagQuery.setParameter("entityId", entityId);
                                            entityTagQuery.setParameter("tagId", tagsql.getId());
                                            EntityTagModel entityTagModel = entityTagQuery.uniqueResult();
                                            if (entityTagModel == null) {
                                                // 绑定tag
                                                entityTagModel = createEntityTag(entityId, tagsql.getId().toString());
                                                session.save(entityTagModel);
                                            }
                                        } else {
                                            // 创建Tag
                                            TagModel newTag = createTag(entitySlug);

                                            EntityTagModel entityTagModel = createEntityTag(entityId, newTag.getId().toString());
                                            session.save(newTag);
                                            session.save(entityTagModel);
                                        }
                                    } else {
                                        EntityModel entityModel = createEntity(entityName, entityType, null, (String)input.get("version"));
                                        session.save(entityModel);
                                        pushEntities.add(entityModel.toDict());
                                        entityId = entityModel.getId().toString();

                                        // 先查找tag————slug
                                        Query<TagModel> tagQuery = session.createQuery(
                                            "FROM TagModel WHERE slug = :slug", TagModel.class);
                                        tagQuery.setParameter("slug", StringUtil.createSlug(entitySlug));
                                        TagModel tagsql = tagQuery.uniqueResult();
                                        if (tagsql != null) {
                                            // 检查是否有这个关系
                                            Query<EntityTagModel> entityTagQuery = session.createQuery( 
                                                "FROM EntityTagModel WHERE entityId = :entityId AND tagId = :tagId", EntityTagModel.class);
                                            entityTagQuery.setParameter("entityId", entityId);
                                            entityTagQuery.setParameter("tagId", tagsql.getId());
                                            EntityTagModel entityTagModel = entityTagQuery.uniqueResult();
                                            if (entityTagModel == null) {
                                                // 绑定tag
                                                entityTagModel = createEntityTag(entityId, tagsql.getId().toString());
                                                session.save(entityTagModel);
                                            }
                                        } else {
                                            // 创建Tag
                                            TagModel newTag = createTag(StringUtil.createSlug(entitySlug));

                                            EntityTagModel entityTagModel = createEntityTag(entityId, newTag.getId().toString());
                                            session.save(newTag);
                                            session.save(entityTagModel);
                                        }

                                        // 先查找tag————slug
                                        tagQuery = session.createQuery(
                                            "FROM TagModel WHERE slug = :slug", TagModel.class);
                                        tagQuery.setParameter("slug", entityName);
                                        tagsql = tagQuery.uniqueResult();
                                        if (tagsql != null) {
                                            // 是否有这个关系   
                                            Query<EntityTagModel> entityTagQuery = session.createQuery( 
                                                "FROM EntityTagModel WHERE entityId = :entityId AND tagId = :tagId", EntityTagModel.class);
                                            entityTagQuery.setParameter("entityId", entityId);
                                            entityTagQuery.setParameter("tagId", tagsql.getId());
                                            EntityTagModel entityTagModel = entityTagQuery.uniqueResult();
                                            if (entityTagModel == null) {
                                                // 绑定tag
                                                entityTagModel = createEntityTag(entityId, tagsql.getId().toString());
                                                session.save(entityTagModel);
                                            }
                                        } else {
                                            // 创建Tag
                                            TagModel newTag = createTag(entityName);

                                            EntityTagModel entityTagModel = createEntityTag(entityId, newTag.getId().toString());
                                            session.save(newTag);
                                            session.save(entityTagModel);
                                        }
                                    }
                                } catch (Exception e) {
                                    // 回滚
                                    if (transaction != null) {
                                        transaction.rollback();
                                    }
                                    throw new RuntimeException("查询实体失败: " + e.getMessage(), e);
                                }
                            }
                        }
                        
                        // 处理实体情报关联
                        String currentSubtype = (String) intelligenceData.get("subtype");// 子平台和实体名称不相等
                        if ((("news".equals(type) || "announcement".equals(type)) && !currentSubtype.equals(entityName)) || "twitter".equals(type)) {
                            try {
                                EntityIntelligenceModel entityIntelligence = new EntityIntelligenceModel();
                                entityIntelligence.setId(UuidCreator.getTimeOrderedEpoch().toString());
                                entityIntelligence.setEntityId(entityId);
                                entityIntelligence.setIntelligenceId((String) clearIntelligenceData.get("id"));
                                
                                // 处理trace
                                @SuppressWarnings("unchecked")
                                List<Map<String, Object>> entityRelations = (List<Map<String, Object>>) analyzedSchemas.get("entity_relations");
                                Map<String, Object> trace = getTrace(entityRelations, entityId, new ArrayList<>(), new HashMap<>());
                                Map<String, Object> allTrace = new HashMap<>();
                                allTrace.put(entityId, trace);
                                entityIntelligence.setTrace(allTrace);

                                entityIntelligence.setCreatedAt(getUtc());
                                entityIntelligence.setUpdatedAt(getUtc());
                                entityIntelligence.setIsDeleted(false);
                                
                                session.save(entityIntelligence);
                            } catch (Exception e) {
                                // 回滚
                                if (transaction != null) {
                                    transaction.rollback();
                                }
                                throw new RuntimeException("保存实体情报关联失败: " + e.getMessage(), e);
                            }
                        }
                        
                        // 处理标签关联
                        // 查询标签是否存在
                        Query<TagModel> tagQuery = session.createQuery(
                            "FROM TagModel WHERE slug = :slug", TagModel.class);
                        tagQuery.setParameter("slug", entityName);
                        TagModel existingTag = tagQuery.uniqueResult();
                        
                        String tagId;
                        tagId = existingTag.getId().toString(); // 必定存在
                        // else {
                        //     // 创建新标签
                        //     try {
                        //         tagId = UuidCreator.getTimeOrderedEpoch().toString();
                        //         TagModel newTag = createTag(entityName);
                        //         session.save(newTag);

                        //         // 创建实体标签关联
                        //         EntityTagModel entityTag = createEntityTag(entityId, tagId);
                        //         session.save(entityTag);
                                
                        //     } catch (Exception e) {
                        //         // 回滚
                        //         if (transaction != null) {
                        //             transaction.rollback();
                        //         }
                        //         throw new RuntimeException("创建标签失败: " + e.getMessage(), e);
                        //     }
                        // }
                        
                        // 创建标签情报关联
                        try {
                            TagIntelligenceModel tagIntelligence = new TagIntelligenceModel();
                            tagIntelligence.setId(UuidCreator.getTimeOrderedEpoch().toString());
                            tagIntelligence.setTagId(tagId);
                            tagIntelligence.setIntelligenceId((String) clearIntelligenceData.get("id"));
                            tagIntelligence.setCreatedAt(getUtc());
                            tagIntelligence.setUpdatedAt(getUtc());
                            tagIntelligence.setIsDeleted(false);
                            // 如果存在则跳过，不存在则创建
                            session.save(tagIntelligence);
                        } catch (Exception e) {
                            // 回滚
                            if (transaction != null) {
                                transaction.rollback();
                            }
                            throw new RuntimeException("创建标签情报关联失败: " + e.getMessage(), e);
                        }
                    }
                    transaction.commit();
                } catch (Exception e) {
                    // 记录数据库错误但不影响算子运行
                    ExceptionHandler.getInstance().handleException(e, "database_operation", input, "数据库入库操作失败");
                    if (transaction != null) {
                        transaction.rollback();
                    }
                    // 抛出异常，让上层异常处理器处理
                    // throw new RuntimeException("数据库入库操作失败: " + e.getMessage(), e);
                } finally {
                    session.close();
                }
                // 3. 处理子集数据
                // 查询匹配的子集
                String hql = "FROM SubsetModel WHERE ";
                List<String> conditions = new ArrayList<>();
                for (String tag : new HashSet<>(intelligenceTags)) {
                    conditions.add("tags LIKE '%" + tag + "%'");
                }
                hql += String.join(" OR ", conditions) + " GROUP BY id";

                Query<SubsetModel> subsetQuery = session.createQuery(hql, SubsetModel.class);
                List<SubsetModel> subsets = subsetQuery.list();
                
                for (SubsetModel subset : subsets) {

                    try {
                        SubsetIntelligenceModel subsetIntelligence = new SubsetIntelligenceModel();
                        subsetIntelligence.setId(UuidCreator.getTimeOrderedEpoch().toString());
                        subsetIntelligence.setSubsetId(subset.getId().toString());
                        subsetIntelligence.setIntelligenceId((String) intelligenceData.get("id"));
                        subsetIntelligence.setCreatedAt(getUtc());
                        subsetIntelligence.setUpdatedAt(getUtc());
                        subsetIntelligence.setIsDeleted(false);
                        session.save(subsetIntelligence);
                    } catch (Exception e) {
                        // 回滚
                        if (transaction != null) {
                            transaction.rollback();
                        }
                        throw new RuntimeException("创建子集情报关联失败: " + e.getMessage(), e);
                    }
                }

                intelligenceData.put("entities", pushEntities);
                intelligenceData.put("tags", intelligenceTags);

                // 发送到RabbitMQ
                try {
                    String messageJson = objectMapper.writeValueAsString(intelligenceData);
                    this.rabbitmqClient.publishMessage("", "dogex-sub-dev", messageJson.getBytes("UTF-8"));
                } catch (Exception e) {
                    // 记录RabbitMQ错误但不影响算子运行
                    ExceptionHandler.getInstance().handleException(e, "rabbitmq_operation", input, "RabbitMQ消息发送失败");
                }

                resultFuture.complete(Arrays.asList(input));
                // resultFuture.complete(Collections.emptyList());
            } catch (Exception e) {
                // 使用ExceptionHandler记录异常，但不影响算子运行
                ExceptionHandler.getInstance().handleException(e, "intelligence_processing", input, "智能推送数据处理失败");
                // 不中断流，继续处理下一条数据，返回原始输入
                resultFuture.complete(Collections.emptyList());
            }
        }
    }

    /**
     * 获取实体trace
     */
    private static Map<String, Object> getTrace(List<Map<String, Object>> entityRelations, String entityId, 
                                       List<String> visited, Map<String, Object> childrenTrace) {
        if (!visited.contains(entityId)) {
            visited.add(entityId);
        }
        
        for (Map<String, Object> relation : entityRelations) {
            if (entityId.equals(relation.get("from_entity"))) {
                String toEntity = (String) relation.get("to_entity");
                if (!visited.contains(toEntity)) {
                    visited.add(toEntity);
                    childrenTrace.put(toEntity, new HashMap<>());
                    @SuppressWarnings("unchecked")
                    List<Map<String, Object>> children = (List<Map<String, Object>>) relation.get("children");
                    if (children != null) {
                        getTrace(children, toEntity, visited, (Map<String, Object>) childrenTrace.get(toEntity));
                    }
                }
            }
        }
        return childrenTrace;
    }

}
