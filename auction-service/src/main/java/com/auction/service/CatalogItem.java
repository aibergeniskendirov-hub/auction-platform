package com.auction.service;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.util.Map;

// Document model (MongoDB): different auction categories need different,
// freeform attributes (a car has "mileage"/"make", a painting has
// "artist"/"medium"). A relational table would need either a huge table
// with mostly-null columns, or a separate table per category. The document
// model lets each item just store whatever attributes make sense for its
// own category, with no schema migration needed to add a new category.
@Document(collection = "items")
public class CatalogItem {

    @Id
    private Long auctionId;
    private String category;
    private Map<String, Object> attributes;

    public CatalogItem() {
    }

    public CatalogItem(Long auctionId, String category, Map<String, Object> attributes) {
        this.auctionId = auctionId;
        this.category = category;
        this.attributes = attributes;
    }

    public Long getAuctionId() {
        return auctionId;
    }

    public void setAuctionId(Long auctionId) {
        this.auctionId = auctionId;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public Map<String, Object> getAttributes() {
        return attributes;
    }

    public void setAttributes(Map<String, Object> attributes) {
        this.attributes = attributes;
    }
}
