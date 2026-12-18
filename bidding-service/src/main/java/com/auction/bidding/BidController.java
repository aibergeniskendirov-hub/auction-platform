package com.auction.bidding;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
public class BidController {

    private final BidService bidService;
    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${app.topic.bid-events}")
    private String bidEventsTopic;

    public BidController(BidService bidService, JdbcTemplate jdbcTemplate, KafkaTemplate<String, String> kafkaTemplate) {
        this.bidService = bidService;
        this.jdbcTemplate = jdbcTemplate;
        this.kafkaTemplate = kafkaTemplate;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("service", "bidding-service", "status", "ok");
    }

    @GetMapping("/bids")
    public List<Map<String, Object>> listBids() {
        return jdbcTemplate.queryForList("SELECT * FROM bids ORDER BY id DESC");
    }

    @GetMapping("/auctions/{auctionId}/state")
    public Map<String, Object> getAuctionState(@PathVariable long auctionId) {
        return jdbcTemplate.queryForMap("SELECT * FROM auction_state WHERE auction_id = ?", auctionId);
    }

    @PostMapping("/auctions/{auctionId}/bids")
    public ResponseEntity<Map<String, Object>> placeBid(@PathVariable long auctionId, @RequestBody Map<String, Object> body) throws Exception {
        String bidderName = String.valueOf(body.get("bidderName"));
        double amount = ((Number) body.get("amount")).doubleValue();

        // the transaction (SELECT ... FOR UPDATE) happens inside bidService;
        // by the time this call returns, it has already committed or rejected
        BidResult result = bidService.placeBid(auctionId, bidderName, amount);

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", result.status);
        response.put("currentHighestBid", result.currentHighestBid);
        response.put("currentHighestBidder", result.currentHighestBidder);

        if ("auction_not_found".equals(result.status)) {
            return new ResponseEntity<>(response, HttpStatus.NOT_FOUND);
        }

        Map<String, Object> event = new LinkedHashMap<>();
        event.put("type", "bid.placed");
        event.put("auctionId", auctionId);
        event.put("bidderName", bidderName);
        event.put("amount", amount);
        event.put("accepted", "accepted".equals(result.status));
        event.put("previousHighestBidder", result.previousHighestBidder);

        String json = objectMapper.writeValueAsString(event);
        kafkaTemplate.send(bidEventsTopic, String.valueOf(auctionId), json);
        System.out.println("[bidding-service] published bid.placed -> " + json);

        if ("rejected".equals(result.status)) {
            return new ResponseEntity<>(response, HttpStatus.CONFLICT);
        }
        return new ResponseEntity<>(response, HttpStatus.OK);
    }
}
