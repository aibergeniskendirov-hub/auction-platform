package com.auction.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
public class AuctionController {

    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final MongoTemplate mongoTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${app.topic.auction-events}")
    private String auctionEventsTopic;

    public AuctionController(JdbcTemplate jdbcTemplate, KafkaTemplate<String, String> kafkaTemplate, MongoTemplate mongoTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.kafkaTemplate = kafkaTemplate;
        this.mongoTemplate = mongoTemplate;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("service", "auction-service", "status", "ok");
    }

    @GetMapping("/auctions")
    public List<Map<String, Object>> listAuctions() {
        return jdbcTemplate.queryForList("SELECT * FROM auctions ORDER BY id DESC");
    }

    @GetMapping("/auctions/{id}")
    public Map<String, Object> getAuction(@PathVariable long id) {
        return jdbcTemplate.queryForMap("SELECT * FROM auctions WHERE id = ?", id);
    }

    @PostMapping("/auctions")
    public ResponseEntity<Map<String, Object>> createAuction(@RequestBody Map<String, Object> body) throws Exception {
        String title = String.valueOf(body.get("title"));
        String description = String.valueOf(body.getOrDefault("description", ""));
        String category = String.valueOf(body.get("category"));
        String sellerName = String.valueOf(body.get("sellerName"));
        double startingPrice = ((Number) body.get("startingPrice")).doubleValue();
        int durationMinutes = ((Number) body.getOrDefault("durationMinutes", 5)).intValue();

        Instant endsAt = Instant.now().plusSeconds(durationMinutes * 60L);

        KeyHolder keyHolder = new GeneratedKeyHolder();
        jdbcTemplate.update(connection -> {
            PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO auctions (title, description, category, seller_name, starting_price, " +
                    "current_highest_bid, status, ends_at) VALUES (?, ?, ?, ?, ?, ?, 'open', ?)",
                    new String[]{"id"});
            ps.setString(1, title);
            ps.setString(2, description);
            ps.setString(3, category);
            ps.setString(4, sellerName);
            ps.setDouble(5, startingPrice);
            ps.setDouble(6, startingPrice);
            ps.setTimestamp(7, Timestamp.from(endsAt));
            return ps;
        }, keyHolder);

        long auctionId = keyHolder.getKey().longValue();

        // the structured, transactional facts (price, status, timing) live in
        // Postgres; whatever freeform attributes this category needs go into
        // MongoDB instead, since they vary per category and don't need
        // row-level locking or ACID transactions the way the price does
        @SuppressWarnings("unchecked")
        Map<String, Object> attributes = (Map<String, Object>) body.get("attributes");
        if (attributes != null) {
            mongoTemplate.save(new CatalogItem(auctionId, category, attributes));
        }

        Map<String, Object> event = new LinkedHashMap<>();
        event.put("type", "auction.created");
        event.put("auctionId", auctionId);
        event.put("title", title);
        event.put("sellerName", sellerName);
        event.put("startingPrice", startingPrice);
        event.put("endsAt", endsAt.toString());

        String json = objectMapper.writeValueAsString(event);
        kafkaTemplate.send(auctionEventsTopic, String.valueOf(auctionId), json);
        System.out.println("[auction-service] published auction.created -> " + json);

        Map<String, Object> auction = jdbcTemplate.queryForMap("SELECT * FROM auctions WHERE id = ?", auctionId);

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("auction", auction);
        response.put("event", event);
        return new ResponseEntity<>(response, HttpStatus.CREATED);
    }
}
