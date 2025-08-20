package com.etl.model;

import org.hibernate.annotations.Type;
import org.hibernate.annotations.TypeDef;
import org.hibernate.annotations.TypeDefs;
import com.fasterxml.jackson.annotation.JsonFormat;
import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;
import com.vladmihalcea.hibernate.type.json.JsonBinaryType;
import com.vladmihalcea.hibernate.type.json.JsonStringType;

import javax.persistence.*;
import java.util.Map;
import java.time.LocalDateTime;
import java.util.UUID;

/**
 * 账户模型类
 */
@TypeDefs({
    @TypeDef(name = "jsonb", typeClass = JsonBinaryType.class),
    @TypeDef(name = "json", typeClass = JsonStringType.class)
})
@Entity
@Table(name = "account")
public class AccountModel {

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

    @Column(name = "twitter_id", nullable = false)
    private Long twitterId;

    @Column(name = "screen_name", nullable = false)
    private String screenName;

    @Column(name = "name", nullable = false)
    private String name;

    @Column(name = "avatar", nullable = false)
    private String avatar;

    @Column(name = "banner")
    private String banner;

    @Column(name = "description", nullable = false)
    private String description;

    @Type(type = "jsonb")
    @Column(name = "desc_urls", columnDefinition = "jsonb", nullable = false)
    private Object descUrls;

    @Type(type = "jsonb")
    @Column(name = "categories", columnDefinition = "jsonb", nullable = false)
    private Object categories;

    @Type(type = "jsonb")
    @Column(name = "display_urls", columnDefinition = "jsonb", nullable = false)
    private Object displayUrls;

    @Type(type = "jsonb")
    @Column(name = "aff_highlight_labels", columnDefinition = "jsonb", nullable = false)
    private Object affHighlightLabels;

    @Column(name = "joined_at", nullable = false)
    private Long joinedAt;

    @Column(name = "verified_status", nullable = false)
    private String verifiedStatus;

    @Column(name = "follower_count", nullable = false)
    private Long followerCount;

    @Column(name = "following_count", nullable = false)
    private Long followingCount;

    @Column(name = "location")
    private String location;

    @Type(type = "jsonb")
    @Column(name = "source", columnDefinition = "jsonb", nullable = false)
    private Map<String, Object> source;

    @Column(name = "level", nullable = false)
    private Integer level = 0;

    @Column(name = "group")
    private Integer group = 0;

    @Column(name = "is_monitoring", nullable = false)
    private Boolean isMonitoring = true;

    @Type(type = "jsonb")
    @Column(name = "tags", columnDefinition = "jsonb", nullable = false)
    private Object tags;

    @Column(name = "version", nullable = false)
    private Integer version = 1;

    @Column(name = "entry_source", nullable = false)
    private String entrySource = "spider";

    // Getters and Setters
    public Long getTwitterId() {
        return twitterId;
    }

    public void setTwitterId(Long twitterId) {
        this.twitterId = twitterId;
    }

    public String getScreenName() {
        return screenName;
    }

    public void setScreenName(String screenName) {
        this.screenName = screenName;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getAvatar() {
        return avatar;
    }

    public void setAvatar(String avatar) {
        this.avatar = avatar;
    }

    public String getBanner() {
        return banner;
    }

    public void setBanner(String banner) {
        this.banner = banner;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public Object getDescUrls() {
        return descUrls;
    }

    public void setDescUrls(Object descUrls) {
        this.descUrls = descUrls;
    }

    public Object getCategories() {
        return categories;
    }

    public void setCategories(Object categories) {
        this.categories = categories;
    }

    public Object getDisplayUrls() {
        return displayUrls;
    }

    public void setDisplayUrls(Object displayUrls) {
        this.displayUrls = displayUrls;
    }

    public Object getAffHighlightLabels() {
        return affHighlightLabels;
    }

    public void setAffHighlightLabels(Object affHighlightLabels) {
        this.affHighlightLabels = affHighlightLabels;
    }

    public Long getJoinedAt() {
        return joinedAt;
    }

    public void setJoinedAt(Long joinedAt) {
        this.joinedAt = joinedAt;
    }

    public String getVerifiedStatus() {
        return verifiedStatus;
    }

    public void setVerifiedStatus(String verifiedStatus) {
        this.verifiedStatus = verifiedStatus;
    }

    public Long getFollowerCount() {
        return followerCount;
    }

    public void setFollowerCount(Long followerCount) {
        this.followerCount = followerCount;
    }

    public Long getFollowingCount() {
        return followingCount;
    }

    public void setFollowingCount(Long followingCount) {
        this.followingCount = followingCount;
    }

    public String getLocation() {
        return location;
    }

    public void setLocation(String location) {
        this.location = location;
    }

    public Map<String, Object> getSource() {
        return source;
    }

    public void setSource(Map<String, Object> source) {
        this.source = source;
    }

    public Integer getLevel() {
        return level;
    }

    public void setLevel(Integer level) {
        this.level = level;
    }

    public Integer getGroup() {
        return group;
    }

    public void setGroup(Integer group) {
        this.group = group;
    }

    public Boolean getIsMonitoring() {
        return isMonitoring;
    }

    public void setIsMonitoring(Boolean isMonitoring) {
        this.isMonitoring = isMonitoring;
    }

    public Object getTags() {
        return tags;
    }

    public void setTags(Object tags) {
        this.tags = tags;
    }

    public Integer getVersion() {
        return version;
    }

    public void setVersion(Integer version) {
        this.version = version;
    }

    public String getEntrySource() {
        return entrySource;
    }

    public void setEntrySource(String entrySource) {
        this.entrySource = entrySource;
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


} 