package com.auction.notification;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentEventsListener {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public PaymentEventsListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @KafkaListener(topics = "${app.topic.payment-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void onPaymentEvent(String message) throws Exception {
        JsonNode event = objectMapper.readTree(message);
        if (!"payment.completed".equals(event.get("type").asText())) {
            return;
        }
        long auctionId = event.get("auctionId").asLong();
        String buyerName = event.get("buyerName").asText();
        String sellerName = event.get("sellerName").asText();
        double amount = event.get("amount").asDouble();

        String buyerMsg = "Auction #" + auctionId + ": congratulations, you won and paid " + amount;
        jdbcTemplate.update(
                "INSERT INTO notifications (auction_id, recipient, message) VALUES (?, ?, ?)",
                auctionId, buyerName, buyerMsg);

        String sellerMsg = "Auction #" + auctionId + ": your item sold for " + amount + " to " + buyerName;
        jdbcTemplate.update(
                "INSERT INTO notifications (auction_id, recipient, message) VALUES (?, ?, ?)",
                auctionId, sellerName, sellerMsg);

        System.out.println("[notification-service] consumed payment.completed (auctionId=" + auctionId
                + ") -> notified buyer and seller");
    }
}
