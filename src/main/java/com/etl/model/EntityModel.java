package com.etl.model;

import org.hibernate.annotations.Type;
import org.hibernate.annotations.TypeDef;
import org.hibernate.annotations.TypeDefs;
import com.vladmihalcea.hibernate.type.json.JsonBinaryType;
import com.vladmihalcea.hibernate.type.json.JsonStringType;

import javax.persistence.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 实体模型类
 */
@TypeDefs({
    @TypeDef(name = "jsonb", typeClass = JsonBinaryType.class),
    @TypeDef(name = "json", typeClass = JsonStringType.class)
})
@Entity
@Table(name = "entity")
public class EntityModel extends BaseEntity {

    @Column(name = "name")
    private String name;

    @Column(name = "slug", unique = true)
    private String slug;

    @Column(name = "type")
    private String type;

    @Column(name = "influence_level")
    private String influenceLevel;

    @Column(name = "influence_score")
    private Double influenceScore;

    @Column(name = "description", columnDefinition = "TEXT")
    private String description;

    @Column(name = "avatar")
    private String avatar;

    @Type(type = "jsonb")
    @Column(name = "locations", columnDefinition = "jsonb")
    private List<String> locations;

    @Column(name = "source")
    private String source;

    @Type(type = "jsonb")
    @Column(name = "extra_data", columnDefinition = "jsonb")
    private Map<String, Object> extraData;

    @Column(name = "is_test")
    private Boolean isTest = false;

    @Column(name = "version")
    private String version;

    @Column(name = "subtype")
    private String subtype;

    // Getters and Setters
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

    public String getInfluenceLevel() {
        return influenceLevel;
    }

    public void setInfluenceLevel(String influenceLevel) {
        this.influenceLevel = influenceLevel;
    }

    public Double getInfluenceScore() {
        return influenceScore;
    }

    public void setInfluenceScore(Double influenceScore) {
        this.influenceScore = influenceScore;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public String getAvatar() {
        return avatar;
    }

    public void setAvatar(String avatar) {
        this.avatar = avatar;
    }

    public List<String> getLocations() {
        return locations;
    }

    public void setLocations(List<String> locations) {
        this.locations = locations;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public Map<String, Object> getExtraData() {
        return extraData;
    }

    public void setExtraData(Map<String, Object> extraData) {
        this.extraData = extraData;
    }

    public Boolean getIsTest() {
        return isTest;
    }

    public void setIsTest(Boolean isTest) {
        this.isTest = isTest;
    }

    public String getVersion() {
        return version;
    }

    public void setVersion(String version) {
        this.version = version;
    }

    public String getSubtype() {
        return subtype;
    }

    public void setSubtype(String subtype) {
        this.subtype = subtype;
    }

    public Map<String, Object> toDict() {
        Map<String, Object> map = new HashMap<>();
        map.put("id", this.getId());
        map.put("created_at", this.getCreatedAt());
        map.put("updated_at", this.getUpdatedAt());
        map.put("is_deleted", this.getIsDeleted());
        map.put("is_visible", this.getIsVisible());
        map.put("name", this.getName());
        map.put("type", this.getType());
        map.put("subtype", this.getSubtype());
        map.put("slug", this.getSlug());
        map.put("influence_level", this.getInfluenceLevel());
        map.put("influence_score", this.getInfluenceScore());
        map.put("description", this.getDescription());
        map.put("avatar", this.getAvatar());
        map.put("locations", this.getLocations());
        map.put("source", this.getSource());
        map.put("extra_data", this.getExtraData());
        map.put("is_test", this.getIsTest());
        map.put("version", this.getVersion());
        map.put("created_at", this.getCreatedAt());
        map.put("updated_at", this.getUpdatedAt());
        map.put("is_deleted", this.getIsDeleted());
        map.put("is_visible", this.getIsVisible());
        return map;
    }
} 