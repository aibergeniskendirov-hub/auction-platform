package com.auction.payment;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.sql.PreparedStatement;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
public class AuctionClosedListener {

    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${app.topic.payment-events}")
    private String paymentEventsTopic;

    public AuctionClosedListener(JdbcTemplate jdbcTemplate, KafkaTemplate<String, String> kafkaTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(topics = "${app.topic.auction-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void onAuctionEvent(String message) throws Exception {
        JsonNode event = objectMapper.readTree(message);
        if (!"auction.closed".equals(event.get("type").asText())) {
            return;
        }
        long auctionId = event.get("auctionId").asLong();
        JsonNode winningBidderNode = event.get("winningBidder");
        if (winningBidderNode == null || winningBidderNode.isNull()) {
            System.out.println("[payment-service] auction " + auctionId + " closed with no bids, nothing to charge");
            return;
        }

        String buyerName = winningBidderNode.asText();
        String sellerName = event.get("sellerName").asText();
        double amount = event.get("winningBid").asDouble();
        String status = "paid"; // simulated: payment always succeeds in this demo

        KeyHolder keyHolder = new GeneratedKeyHolder();
        jdbcTemplate.update(connection -> {
            PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO payments (auction_id, buyer_name, amount, status) VALUES (?, ?, ?, ?)",
                    new String[]{"id"});
            ps.setLong(1, auctionId);
            ps.setString(2, buyerName);
            ps.setDouble(3, amount);
            ps.setString(4, status);
            return ps;
        }, keyHolder);

        long paymentId = keyHolder.getKey().longValue();

        Map<String, Object> paymentEvent = new LinkedHashMap<>();
        paymentEvent.put("type", "payment.completed");
        paymentEvent.put("paymentId", paymentId);
        paymentEvent.put("auctionId", auctionId);
        paymentEvent.put("buyerName", buyerName);
        paymentEvent.put("sellerName", sellerName);
        paymentEvent.put("amount", amount);
        paymentEvent.put("status", status);

        String json = objectMapper.writeValueAsString(paymentEvent);
        kafkaTemplate.send(paymentEventsTopic, String.valueOf(auctionId), json);

        System.out.println("[payment-service] consumed auction.closed (auctionId=" + auctionId
                + ") -> charged " + buyerName + " " + amount + ", published payment.completed");
    }
}
