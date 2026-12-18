package com.auction.bidding;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class AuctionEventsListener {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public AuctionEventsListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @KafkaListener(topics = "${app.topic.auction-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void onAuctionEvent(String message) throws Exception {
        JsonNode event = objectMapper.readTree(message);
        String type = event.get("type").asText();
        long auctionId = event.get("auctionId").asLong();

        if ("auction.created".equals(type)) {
            double startingPrice = event.get("startingPrice").asDouble();
            jdbcTemplate.update(
                    "INSERT INTO auction_state (auction_id, current_highest_bid, status) VALUES (?, ?, 'open') " +
                    "ON CONFLICT (auction_id) DO NOTHING",
                    auctionId, startingPrice);
            System.out.println("[bidding-service] consumed auction.created (auctionId=" + auctionId + ") -> registered for bidding");
        } else if ("auction.closed".equals(type)) {
            jdbcTemplate.update("UPDATE auction_state SET status = 'closed' WHERE auction_id = ?", auctionId);
            System.out.println("[bidding-service] consumed auction.closed (auctionId=" + auctionId + ") -> bidding locked");
        }
    }
}
