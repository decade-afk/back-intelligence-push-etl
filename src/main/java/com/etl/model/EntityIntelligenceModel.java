package com.etl.model;

import org.hibernate.annotations.Type;
import org.hibernate.annotations.TypeDef;
import org.hibernate.annotations.TypeDefs;
import com.vladmihalcea.hibernate.type.json.JsonBinaryType;
import com.vladmihalcea.hibernate.type.json.JsonStringType;
import com.fasterxml.jackson.annotation.JsonFormat;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import javax.persistence.*;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

/**
 * 实体情报关联模型类
 */
@TypeDefs({
    @TypeDef(name = "jsonb", typeClass = JsonBinaryType.class),
    @TypeDef(name = "json", typeClass = JsonStringType.class)
})
@Entity
@Table(name = "entity_intelligence")
public class EntityIntelligenceModel{

    @Id
    @GeneratedValue(strategy = GenerationType.AUTO)
    @Column(columnDefinition = "uuid")
    private UUID id;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime createdAt;

    @UpdateTimestamp
    @Column(name = "updated_at", nullable = false)
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime updatedAt;

    @Column(name = "is_deleted", nullable = false)
    private Boolean isDeleted = false;


    @Column(name = "entity_id", nullable = false)
    @GeneratedValue(strategy = GenerationType.AUTO)
    private UUID entityId;

    @Column(name = "intelligence_id", nullable = false)
    @GeneratedValue(strategy = GenerationType.AUTO)
    private UUID intelligence_id;

    @Column(name = "master_type")
    private String masterType;

    @Column(name = "master_id")
    private String masterId;

    @Column(name = "type")
    private String type;

    @Type(type = "jsonb")
    @Column(name = "trace", columnDefinition = "jsonb")
    private Map<String, Object> trace;

    // Getters and Setters
    public String getEntityId() {
        return entityId.toString();
    }

    public void setEntityId(String entityId) {
        this.entityId = UUID.fromString(entityId);
    }

    public String getIntelligenceId() {
        return intelligence_id.toString();
    }

    public void setIntelligenceId(String intelligenceId) {
        this.intelligence_id = UUID.fromString(intelligenceId);
    }

    public String getMasterType() {
        return masterType;
    }

    public void setMasterType(String masterType) {
        this.masterType = masterType;
    }

    public String getMasterId() {
        return masterId;
    }

    public void setMasterId(String masterId) {
        this.masterId = masterId;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public Map<String, Object> getTrace() {
        return trace;
    }

    public void setTrace(Map<String, Object> trace) {
        this.trace = trace;
    }

    // Getters and Setters
    public UUID getId() {
        return id;
    }

    public void setId(UUID id) {
        this.id = id;
    }

    // 重载方法，保持向后兼容性
    public void setId(String id) {
        if (id != null) {
            this.id = UUID.fromString(id);
        }
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    public LocalDateTime getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(LocalDateTime updatedAt) {
        this.updatedAt = updatedAt;
    }

    public Boolean getIsDeleted() {
        return isDeleted;
    }

    public void setIsDeleted(Boolean isDeleted) {
        this.isDeleted = isDeleted;
    }
} 