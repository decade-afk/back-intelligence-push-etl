package com.etl.model;

import javax.persistence.*;

/**
 * 标签模型类
 */
@Entity
@Table(name = "tag")
public class TagModel extends BaseEntity {

    @Column(name = "slug", nullable = false)
    private String slug;

    // Getters and Setters
    public String getSlug() {
        return slug;
    }

    public void setSlug(String slug) {
        this.slug = slug;
    }
} 