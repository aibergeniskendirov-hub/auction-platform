package com.auction.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

// Auction Service keeps its own read-model copy of "current highest bid" for
// fast display/listing. This copy is eventually consistent: the authoritative
// decision of who is winning is made transactionally inside Bidding Service
// (see BidController there). This is a deliberate trade-off: strong
// consistency where money/conflicts matter, eventual consistency for display.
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
        boolean accepted = event.get("accepted").asBoolean();
        if (!accepted) {
            return;
        }
        long auctionId = event.get("auctionId").asLong();
        double amount = event.get("amount").asDouble();
        String bidderName = event.get("bidderName").asText();

        jdbcTemplate.update(
                "UPDATE auctions SET current_highest_bid = ?, current_highest_bidder = ? WHERE id = ?",
                amount, bidderName, auctionId);

        System.out.println("[auction-service] consumed bid.placed (auctionId=" + auctionId
                + ") -> updated display copy, highest=" + amount + " by " + bidderName);
    }
}
