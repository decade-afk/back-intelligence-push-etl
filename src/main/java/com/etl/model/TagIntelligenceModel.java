package com.etl.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import javax.persistence.*;
import java.time.LocalDateTime;
import java.util.UUID;

/**
 * 标签情报关联模型类
 */
@Entity
@Table(name = "tag_intelligence")
public class TagIntelligenceModel{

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

    @Column(name = "intelligence_id", nullable = false)
    private UUID intelligenceId;

    @Column(name = "tag_id", nullable = false)
    private UUID tagId;

    @Column(name = "type")
    private String type;

    // Getters and Setters
    public String getIntelligenceId() {
        return intelligenceId.toString();
    }

    public void setIntelligenceId(String intelligenceId) {
        this.intelligenceId = UUID.fromString(intelligenceId);
    }

    public String getTagId() {
        return tagId.toString();
    }

    public void setTagId(String tagId) {
        this.tagId = UUID.fromString(tagId);
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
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