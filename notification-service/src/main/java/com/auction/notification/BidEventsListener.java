package com.auction.notification;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class BidEventsListener {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public BidEventsListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @KafkaListener(topics = "${app.topic.bid-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void onBidEvent(String message) throws Exception {
        JsonNode event = objectMapper.readTree(message);
        if (!"bid.placed".equals(event.get("type").asText())) {
            return;
        }
        if (!event.get("accepted").asBoolean()) {
            return;
        }
        long auctionId = event.get("auctionId").asLong();
        String bidderName = event.get("bidderName").asText();
        double amount = event.get("amount").asDouble();
        JsonNode previousNode = event.get("previousHighestBidder");

        if (previousNode != null && !previousNode.isNull()) {
            String previousBidder = previousNode.asText();
            if (!previousBidder.equals(bidderName)) {
                String msg = "Auction #" + auctionId + ": you were outbid, new highest bid is " + amount;
                jdbcTemplate.update(
                        "INSERT INTO notifications (auction_id, recipient, message) VALUES (?, ?, ?)",
                        auctionId, previousBidder, msg);
                System.out.println("[notification-service] notified " + previousBidder + ": " + msg);
            }
        }
    }
}
