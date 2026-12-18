package com.auction.service;

import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
public class CatalogController {

    private final MongoTemplate mongoTemplate;

    public CatalogController(MongoTemplate mongoTemplate) {
        this.mongoTemplate = mongoTemplate;
    }

    @GetMapping("/auctions/{auctionId}/catalog")
    public ResponseEntity<CatalogItem> getCatalogItem(@PathVariable long auctionId) {
        CatalogItem item = mongoTemplate.findById(auctionId, CatalogItem.class);
        if (item == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(item);
    }

    @GetMapping("/catalog")
    public java.util.List<CatalogItem> listCatalog() {
        return mongoTemplate.findAll(CatalogItem.class);
    }
}
