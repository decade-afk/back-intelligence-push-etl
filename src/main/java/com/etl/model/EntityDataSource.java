package com.etl.model;

import org.hibernate.annotations.Type;
import org.hibernate.annotations.TypeDef;
import org.hibernate.annotations.TypeDefs;
import com.vladmihalcea.hibernate.type.json.JsonBinaryType;
import com.vladmihalcea.hibernate.type.json.JsonStringType;

import javax.persistence.*;
import java.util.Map;
import java.util.UUID;

/**
 * 实体数据源模型类
 */
@TypeDefs({
    @TypeDef(name = "jsonb", typeClass = JsonBinaryType.class),
    @TypeDef(name = "json", typeClass = JsonStringType.class)
})
@Entity
@Table(name = "entity_datasource")
public class EntityDataSource extends BaseEntity {

    @Column(name = "entity_id", nullable = false)
    private UUID entityId;

    @Column(name = "account_type", nullable = false)
    private String accountType;

    @Column(name = "account_id", nullable = false)
    @GeneratedValue(strategy = GenerationType.AUTO)
    private UUID accountId;

    @Column(name = "account_slug")
    private String accountSlug;

    @Column(name = "url")
    private String url;

    @Type(type = "jsonb")
    @Column(name = "extra_data", columnDefinition = "jsonb")
    private Map<String, Object> extraData;

    // Getters and Setters
    public String getEntityId() {
        return entityId.toString();
    }

    public void setEntityId(String entityId) {
        this.entityId = UUID.fromString(entityId);
    }

    public String getAccountType() {
        return accountType;
    }

    public void setAccountType(String accountType) {
        this.accountType = accountType;
    }

    public String getAccountId() {
        // 转为String
        return accountId.toString();
    }

    public void setAccountId(String accountId) {
        this.accountId = UUID.fromString(accountId);
    }

    public String getAccountSlug() {
        return accountSlug;
    }

    public void setAccountSlug(String accountSlug) {
        this.accountSlug = accountSlug;
    }

    public String getUrl() {
        return url;
    }

    public void setUrl(String url) {
        this.url = url;
    }

    public Map<String, Object> getExtraData() {
        return extraData;
    }

    public void setExtraData(Map<String, Object> extraData) {
        this.extraData = extraData;
    }
} 