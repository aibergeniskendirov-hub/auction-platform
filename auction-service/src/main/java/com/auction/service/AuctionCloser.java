package com.auction.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

// Periodically checks for auctions whose end time has passed and closes them,
// publishing auction.closed so Payment Service can charge the winner.
@Component
public class AuctionCloser {

    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${app.topic.auction-events}")
    private String auctionEventsTopic;

    public AuctionCloser(JdbcTemplate jdbcTemplate, KafkaTemplate<String, String> kafkaTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedRate = 10000)
    public void closeExpiredAuctions() {
        List<Map<String, Object>> expired = jdbcTemplate.queryForList(
                "SELECT * FROM auctions WHERE status = 'open' AND ends_at <= now()");

        for (Map<String, Object> auction : expired) {
            long auctionId = ((Number) auction.get("id")).longValue();
            Object highestBid = auction.get("current_highest_bid");
            Object highestBidder = auction.get("current_highest_bidder");
            String sellerName = String.valueOf(auction.get("seller_name"));

            jdbcTemplate.update(
                    "UPDATE auctions SET status = 'closed', winning_bid = current_highest_bid, " +
                    "winning_bidder = current_highest_bidder WHERE id = ?",
                    auctionId);

            Map<String, Object> event = new LinkedHashMap<>();
            event.put("type", "auction.closed");
            event.put("auctionId", auctionId);
            event.put("sellerName", sellerName);
            event.put("winningBid", highestBidder != null ? highestBid : null);
            event.put("winningBidder", highestBidder);

            try {
                String json = objectMapper.writeValueAsString(event);
                kafkaTemplate.send(auctionEventsTopic, String.valueOf(auctionId), json);
                System.out.println("[auction-service] published auction.closed -> " + json);
            } catch (Exception e) {
                System.err.println("[auction-service] failed to publish auction.closed: " + e.getMessage());
            }
        }
    }
}
