package com.etl.util;

import java.util.HashMap;
import java.util.Map;

/**
 * 字符串工具类
 */
public class StringUtil {

    /**
     * 标准化实体类型（将'people'/'figure'统一为'figure'）
     */
    public static String getType(String typeName) {
        if ("people".equals(typeName) || "figure".equals(typeName)) {
            return "figure";
        }
        return "project";
    }

    /**
     * 清理Map中的空值（null/空字符串/空列表/空Map）
     */
    public static Map<String, Object> removeEmptyValues(Map<String, Object> data) {
        Map<String, Object> result = new HashMap<>();
        for (Map.Entry<String, Object> entry : data.entrySet()) {
            Object value = entry.getValue();
            if (value != null && !"".equals(value) && 
                !(value instanceof Iterable && !((Iterable<?>) value).iterator().hasNext()) &&
                !(value instanceof Map && ((Map<?, ?>) value).isEmpty())) {
                result.put(entry.getKey(), value);
            }
        }
        return result;
    }

    /**
     * 从文本中提取首句作为标题（自动添加省略号）
     */
    public static String splitSentencesToTitle(String text, int level) {
        if (text == null || text.trim().isEmpty()) {
            return "";
        }

        String[] sentences = text.split("(?<=[。！？!?])");
        if (sentences.length == 0) {
            return "";
        }

        String first = sentences[0].trim();
        if (first.isEmpty()) {
            return "";
        }

        // 处理结尾并截断
        if (first.endsWith("。") || first.endsWith("！") || first.endsWith("？") || 
            first.endsWith("!") || first.endsWith("?")) {
            first = first.substring(0, first.length() - 1) + "...";
        } else {
            first += "...";
        }

        if (first.length() > 88) {
            first = first.substring(0, 88) + "...";
        }

        return first;
    }

    /**
     * 设置slug
     */
    public static String createSlug(String name) {
        return name.toLowerCase().replace(" ", "");
    }
} 