package com.etl.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.hibernate.annotations.Type;
import org.hibernate.annotations.TypeDef;
import org.hibernate.annotations.TypeDefs;
import com.vladmihalcea.hibernate.type.json.JsonBinaryType;
import com.vladmihalcea.hibernate.type.json.JsonStringType;

import javax.persistence.*;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 情报实体类
 */
@TypeDefs({
    @TypeDef(name = "jsonb", typeClass = JsonBinaryType.class),
    @TypeDef(name = "json", typeClass = JsonStringType.class)
})
@Entity
@Table(name = "intelligence")
public class IntelligenceModel extends BaseEntity {

    @Column(name = "published_at", nullable = false)
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime publishedAt;

    @Column(name = "is_valuable", nullable = false)
    private Boolean isValuable = false;

    @Column(name = "source_id", nullable = false)
    private UUID sourceId;

    @Column(name = "source_url", nullable = false, columnDefinition = "TEXT")
    private String sourceUrl;

    @Column(name = "type", nullable = false)
    private String type;

    @Column(name = "subtype")
    private String subtype;

    @Column(name = "title", columnDefinition = "TEXT")
    private String title;

    @Column(name = "content", columnDefinition = "TEXT")
    private String content;

    @Column(name = "abstract", columnDefinition = "TEXT")
    private String abstractContent;

    @Type(type = "jsonb")
    @Column(name = "tags", columnDefinition = "jsonb")
    private List<String> tags;

    @Type(type = "jsonb")
    @Column(name = "extra_datas", columnDefinition = "jsonb")
    private Map<String, Object> extraDatas;

    @Type(type = "jsonb")
    @Column(name = "medias", columnDefinition = "jsonb")
    private List<Map<String, Object>> medias;

    @Type(type = "jsonb")
    @Column(name = "analyzed", columnDefinition = "jsonb", nullable = false)
    private Map<String, Object> analyzed;

    @Column(name = "score", nullable = false)
    private Double score = 0.0;

    // Getters and Setters
    public LocalDateTime getPublishedAt() {
        return publishedAt;
    }

    public void setPublishedAt(LocalDateTime publishedAt) {
        this.publishedAt = publishedAt;
    }

    public Boolean getIsValuable() {
        return isValuable;
    }

    public void setIsValuable(Boolean isValuable) {
        this.isValuable = isValuable;
    }

    public String getSourceId() {
        return sourceId.toString();
    }

    public void setSourceId(String sourceId) {
        this.sourceId = UUID.fromString(sourceId);
    }

    public String getSourceUrl() {
        return sourceUrl;
    }

    public void setSourceUrl(String sourceUrl) {
        this.sourceUrl = sourceUrl;
    }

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

    @JsonProperty("abstract")
    public String getAbstractContent() {
        return abstractContent;
    }

    public void setAbstractContent(String abstractContent) {
        this.abstractContent = abstractContent;
    }

    public List<String> getTags() {
        return tags;
    }

    public void setTags(List<String> tags) {
        this.tags = tags;
    }

    public Map<String, Object> getExtraDatas() {
        return extraDatas;
    }

    public void setExtraDatas(Map<String, Object> extraDatas) {
        this.extraDatas = extraDatas;
    }

    public List<Map<String, Object>> getMedias() {
        return medias;
    }

    public void setMedias(List<Map<String, Object>> medias) {
        this.medias = medias;
    }

    public Map<String, Object> getAnalyzed() {
        return analyzed;
    }

    public void setAnalyzed(Map<String, Object> analyzed) {
        this.analyzed = analyzed;
    }

    public Double getScore() {
        return score;
    }

    public void setScore(Double score) {
        this.score = score;
    }
} 