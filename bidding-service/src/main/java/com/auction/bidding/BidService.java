package com.auction.bidding;

import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;

@Service
public class BidService {

    private final JdbcTemplate jdbcTemplate;

    public BidService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    // SELECT ... FOR UPDATE locks the auction_state row for the duration of
    // this transaction. If two bids for the same auction arrive at the same
    // time, the database itself serializes them: the second transaction
    // blocks on the lock until the first commits, then re-reads the
    // already-updated current_highest_bid before deciding accept/reject.
    // This is what prevents a "lost update" race condition between
    // concurrent bidders without any application-level locking.
    @Transactional
    public BidResult placeBid(long auctionId, String bidderName, double amount) {
        Map<String, Object> state;
        try {
            state = jdbcTemplate.queryForMap(
                    "SELECT * FROM auction_state WHERE auction_id = ? FOR UPDATE", auctionId);
        } catch (EmptyResultDataAccessException e) {
            return new BidResult("auction_not_found", 0, null, null);
        }

        String status = String.valueOf(state.get("status"));
        double currentHighestBid = ((Number) state.get("current_highest_bid")).doubleValue();
        String currentHighestBidder = (String) state.get("current_highest_bidder");

        if (!"open".equals(status)) {
            jdbcTemplate.update(
                    "INSERT INTO bids (auction_id, bidder_name, amount, accepted) VALUES (?, ?, ?, false)",
                    auctionId, bidderName, amount);
            return new BidResult("rejected", currentHighestBid, currentHighestBidder, null);
        }

        if (amount <= currentHighestBid) {
            jdbcTemplate.update(
                    "INSERT INTO bids (auction_id, bidder_name, amount, accepted) VALUES (?, ?, ?, false)",
                    auctionId, bidderName, amount);
            return new BidResult("rejected", currentHighestBid, currentHighestBidder, null);
        }

        String previousHighestBidder = currentHighestBidder;

        jdbcTemplate.update(
                "UPDATE auction_state SET current_highest_bid = ?, current_highest_bidder = ? WHERE auction_id = ?",
                amount, bidderName, auctionId);
        jdbcTemplate.update(
                "INSERT INTO bids (auction_id, bidder_name, amount, accepted) VALUES (?, ?, ?, true)",
                auctionId, bidderName, amount);

        return new BidResult("accepted", amount, bidderName, previousHighestBidder);
    }
}
