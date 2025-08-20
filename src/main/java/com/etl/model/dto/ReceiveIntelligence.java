package com.etl.model.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

import javax.validation.Valid;
import javax.validation.constraints.NotNull;
import java.util.List;
import java.util.Map;

/**
 * 接收情报DTO
 */
public class ReceiveIntelligence {

    @NotNull
    private String type;

    private String subtype;

    @NotNull
    private Long timestamp;

    @NotNull
    @Valid
    private Analyzed analyzed;

    @NotNull
    @Valid
    private BaseIntelligence data;

    public static class Analyzed {
        @NotNull
        private Double score;

        @NotNull
        private I18n analyzed;

        @NotNull
        private Boolean isValuable;

        @NotNull
        private List<Entity> entities;

        private List<Map<String, Object>> entityRelations;

        // Getters and Setters
        public Double getScore() {
            return score;
        }

        public void setScore(Double score) {
            this.score = score;
        }

        public I18n getAnalyzed() {
            return analyzed;
        }

        public void setAnalyzed(I18n analyzed) {
            this.analyzed = analyzed;
        }

        public Boolean getIsValuable() {
            return isValuable;
        }

        public void setIsValuable(Boolean isValuable) {
            this.isValuable = isValuable;
        }

        public List<Entity> getEntities() {
            return entities;
        }

        public void setEntities(List<Entity> entities) {
            this.entities = entities;
        }

        public List<Map<String, Object>> getEntityRelations() {
            return entityRelations;
        }

        public void setEntityRelations(List<Map<String, Object>> entityRelations) {
            this.entityRelations = entityRelations;
        }
    }

    public static class I18n {
        private String zh;
        private String en;

        // Getters and Setters
        public String getZh() {
            return zh;
        }

        public void setZh(String zh) {
            this.zh = zh;
        }

        public String getEn() {
            return en;
        }

        public void setEn(String en) {
            this.en = en;
        }
    }

    public static class Entity {
        @NotNull
        private String id;

        @NotNull
        private String name;

        @NotNull
        private String slug;

        @NotNull
        private String type;

        private String description;

        // Getters and Setters
        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public String getSlug() {
            return slug;
        }

        public void setSlug(String slug) {
            this.slug = slug;
        }

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public String getDescription() {
            return description;
        }

        public void setDescription(String description) {
            this.description = description;
        }
    }

    public static class BaseIntelligence {
        @NotNull
        private String id;

        @NotNull
        private String sourceId;

        @NotNull
        private String sourceUrl;

        private String originUrl = "";

        @NotNull
        private Long publishedAt;

        private String title;

        private String content;

        @JsonProperty("abstract")
        private String abstractContent;

        private List<Media> medias;

        @NotNull
        private List<String> tags;

        private String lang = "zh";

        private String author = "";

        private String coverImg = "";

        private Map<String, Object> extraDatas;

        private Map<String, Object> sender;

        private List<String> actions;

        private Map<String, Object> newData;

        private Map<String, Object> oldData;

        private List<Map<String, Object>> article;

        private Map<String, Object> senderInfo;

        private List<Map<String, Object>> urls;

        private List<Map<String, Object>> threads;

        private Long tweetId;

        private Map<String, Object> quote;

        private List<Map<String, Object>> repost;

        private List<Map<String, Object>> outsideData;

        private List<Map<String, Object>> comments;

        // Getters and Setters
        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getSourceId() {
            return sourceId;
        }

        public void setSourceId(String sourceId) {
            this.sourceId = sourceId;
        }

        public String getSourceUrl() {
            return sourceUrl;
        }

        public void setSourceUrl(String sourceUrl) {
            this.sourceUrl = sourceUrl;
        }

        public String getOriginUrl() {
            return originUrl;
        }

        public void setOriginUrl(String originUrl) {
            this.originUrl = originUrl;
        }

        public Long getPublishedAt() {
            return publishedAt;
        }

        public void setPublishedAt(Long publishedAt) {
            this.publishedAt = publishedAt;
        }

        public String getTitle() {
            return title;
        }

        public void setTitle(String title) {
            this.title = title;
        }

        public String getContent() {
            return content;
        }

        public void setContent(String content) {
            this.content = content;
        }

        public String getAbstractContent() {
            return abstractContent;
        }

        public void setAbstractContent(String abstractContent) {
            this.abstractContent = abstractContent;
        }

        public List<Media> getMedias() {
            return medias;
        }

        public void setMedias(List<Media> medias) {
            this.medias = medias;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(List<String> tags) {
            this.tags = tags;
        }

        public String getLang() {
            return lang;
        }

        public void setLang(String lang) {
            this.lang = lang;
        }

        public String getAuthor() {
            return author;
        }

        public void setAuthor(String author) {
            this.author = author;
        }

        public String getCoverImg() {
            return coverImg;
        }

        public void setCoverImg(String coverImg) {
            this.coverImg = coverImg;
        }

        public Map<String, Object> getExtraDatas() {
            return extraDatas;
        }

        public void setExtraDatas(Map<String, Object> extraDatas) {
            this.extraDatas = extraDatas;
        }

        public Map<String, Object> getSender() {
            return sender;
        }

        public void setSender(Map<String, Object> sender) {
            this.sender = sender;
        }

        public List<String> getActions() {
            return actions;
        }

        public void setActions(List<String> actions) {
            this.actions = actions;
        }

        public Map<String, Object> getNewData() {
            return newData;
        }

        public void setNewData(Map<String, Object> newData) {
            this.newData = newData;
        }

        public Map<String, Object> getOldData() {
            return oldData;
        }

        public void setOldData(Map<String, Object> oldData) {
            this.oldData = oldData;
        }

        public List<Map<String, Object>> getArticle() {
            return article;
        }

        public void setArticle(List<Map<String, Object>> article) {
            this.article = article;
        }

        public Map<String, Object> getSenderInfo() {
            return senderInfo;
        }

        public void setSenderInfo(Map<String, Object> senderInfo) {
            this.senderInfo = senderInfo;
        }

        public List<Map<String, Object>> getUrls() {
            return urls;
        }

        public void setUrls(List<Map<String, Object>> urls) {
            this.urls = urls;
        }

        public List<Map<String, Object>> getThreads() {
            return threads;
        }

        public void setThreads(List<Map<String, Object>> threads) {
            this.threads = threads;
        }

        public Long getTweetId() {
            return tweetId;
        }

        public void setTweetId(Long tweetId) {
            this.tweetId = tweetId;
        }

        public Map<String, Object> getQuote() {
            return quote;
        }

        public void setQuote(Map<String, Object> quote) {
            this.quote = quote;
        }

        public List<Map<String, Object>> getRepost() {
            return repost;
        }

        public void setRepost(List<Map<String, Object>> repost) {
            this.repost = repost;
        }

        public List<Map<String, Object>> getOutsideData() {
            return outsideData;
        }

        public void setOutsideData(List<Map<String, Object>> outsideData) {
            this.outsideData = outsideData;
        }

        public List<Map<String, Object>> getComments() {
            return comments;
        }

        public void setComments(List<Map<String, Object>> comments) {
            this.comments = comments;
        }
    }

    public static class Media {
        @NotNull
        private String url;

        @NotNull
        private String type;

        // Getters and Setters
        public String getUrl() {
            return url;
        }

        public void setUrl(String url) {
            this.url = url;
        }

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }
    }

    // Getters and Setters
    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getSubtype() {
        return subtype;
    }

    public void setSubtype(String subtype) {
        this.subtype = subtype;
    }

    public Long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }

    public Analyzed getAnalyzed() {
        return analyzed;
    }

    public void setAnalyzed(Analyzed analyzed) {
        this.analyzed = analyzed;
    }

    public BaseIntelligence getData() {
        return data;
    }

    public void setData(BaseIntelligence data) {
        this.data = data;
    }
} 