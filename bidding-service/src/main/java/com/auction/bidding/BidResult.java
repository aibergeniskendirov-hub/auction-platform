package com.auction.bidding;

public class BidResult {
    public final String status; // "accepted", "rejected", "auction_not_found"
    public final double currentHighestBid;
    public final String currentHighestBidder;
    public final String previousHighestBidder; // who got outbid, if anyone

    public BidResult(String status, double currentHighestBid, String currentHighestBidder, String previousHighestBidder) {
        this.status = status;
        this.currentHighestBid = currentHighestBid;
        this.currentHighestBidder = currentHighestBidder;
        this.previousHighestBidder = previousHighestBidder;
    }
}
