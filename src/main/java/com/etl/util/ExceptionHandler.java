package com.etl.util;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.format.DateTimeFormatter;

/**
 * 异常处理工具类
 * 用于统一处理异常并发送到错误队列
 * 使用单例模式确保全局唯一实例
 */
public class ExceptionHandler {
    private static final Logger logger = LoggerFactory.getLogger(ExceptionHandler.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    
    // 单例实例
    private static volatile ExceptionHandler instance;
    
    private RabbitMQManager errorQueueManager;
    
    /**
     * 私有构造函数，防止外部实例化
     */
    private ExceptionHandler() {}
    
    /**
     * 获取单例实例
     */
    public static ExceptionHandler getInstance() {
        if (instance == null) {
            synchronized (ExceptionHandler.class) {
                if (instance == null) {
                    instance = new ExceptionHandler();
                }
            }
        }
        return instance;
    }
    
    /**
     * 初始化错误队列管理器
     */
    public void initializeErrorQueue(RabbitMQManager manager) {
        this.errorQueueManager = manager;
    }
    
    /**
     * 处理异常并发送到错误队列
     */
    public void handleException(Exception e, String stage, Object inputData, String additionalInfo) {
        try {
            // 构建错误信息（符合您的格式）
            ObjectNode errorInfo = objectMapper.createObjectNode();
            errorInfo.put("error", e.getMessage());
            errorInfo.put("type", "error");
            errorInfo.set("data", objectMapper.createObjectNode());
            errorInfo.put("version", "V1.0.0");
            errorInfo.put("topic_id", "error-" + System.currentTimeMillis());
            errorInfo.put("timestamp", String.valueOf(System.currentTimeMillis()));
            
            // 添加额外的错误信息到data字段
            ObjectNode dataNode = (ObjectNode) errorInfo.get("data");
            dataNode.put("stage", stage);
            dataNode.put("error_type", e.getClass().getSimpleName());
            dataNode.put("additional_info", additionalInfo != null ? additionalInfo : "");
            
            // 添加堆栈信息（前5行）
            StackTraceElement[] stackTrace = e.getStackTrace();
            StringBuilder stackTraceStr = new StringBuilder();
            for (int i = 0; i < Math.min(5, stackTrace.length); i++) {
                stackTraceStr.append(stackTrace[i].toString()).append("\n");
            }
            dataNode.put("stack_trace", stackTraceStr.toString());
            
            // 添加输入数据
            if (inputData != null) {
                try {
                    if (inputData instanceof String) {
                        dataNode.put("input_data", (String) inputData);
                    } else {
                        dataNode.set("input_data", objectMapper.valueToTree(inputData));
                    }
                } catch (Exception ex) {
                    dataNode.put("input_data", "无法序列化输入数据: " + ex.getMessage());
                }
            }
            
            // 发送到错误队列
            if (this.errorQueueManager != null && this.errorQueueManager.isConnected()) {
                String errorMessage = objectMapper.writeValueAsString(errorInfo);
                this.errorQueueManager.publishMessage("", "dogex-intelligence-analyzed-error", errorMessage.getBytes());
                logger.info("异常已发送到错误队列: stage={}, error={}", stage, e.getMessage());
            } else {
                logger.error("错误队列未连接，无法发送异常信息: stage={}, error={}", stage, e.getMessage());
            }
            
        } catch (Exception ex) {
            logger.error("处理异常时发生错误: {}", ex.getMessage(), ex);
        }
    }
    
    /**
     * 处理异常（简化版本）
     */
    public void handleException(Exception e, String stage, Object inputData) {
        handleException(e, stage, inputData, null);
    }
    
    /**
     * 处理异常（最简化版本）
     */
    public void handleException(Exception e, String stage) {
        handleException(e, stage, null, null);
    }
    
    /**
     * 创建自定义异常
     */
    public static class ProcessingException extends RuntimeException {
        private final String stage;
        private final Object inputData;
        
        public ProcessingException(String message, String stage, Object inputData, Throwable cause) {
            super(message, cause);
            this.stage = stage;
            this.inputData = inputData;
        }
        
        public ProcessingException(String message, String stage, Object inputData) {
            super(message);
            this.stage = stage;
            this.inputData = inputData;
        }
        
        public String getStage() {
            return stage;
        }
        
        public Object getInputData() {
            return inputData;
        }
    }
}