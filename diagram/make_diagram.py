# -*- coding: utf-8 -*-
from PIL import Image, ImageDraw, ImageFont
import os
import math

SCRATCH = os.path.dirname(os.path.abspath(__file__))

def font(size):
    path = "/System/Library/Fonts/Supplemental/Arial.ttf"
    if os.path.exists(path):
        return ImageFont.truetype(path, size)
    return ImageFont.load_default()

BLACK = (0, 0, 0)
WHITE = (255, 255, 255)

def box(d, xy, outline=BLACK, width=1, fill=WHITE):
    d.rectangle(xy, fill=fill, outline=outline, width=width)

def centered_text(d, cx, cy, text, f):
    bbox = d.textbbox((0, 0), text, font=f)
    w, h = bbox[2] - bbox[0], bbox[3] - bbox[1]
    d.text((cx - w / 2 - bbox[0], cy - h / 2 - bbox[1]), text, font=f, fill=BLACK)

def multiline(d, cx, y, lines, f, gap=4):
    cy = y
    for line in lines:
        bbox = d.textbbox((0, 0), line, font=f)
        h = bbox[3] - bbox[1]
        centered_text(d, cx, cy + h / 2, line, f)
        cy += h + gap
    return cy

def service_box(d, xy, title, lines, db_name):
    x0, y0, x1, y1 = xy
    box(d, xy)
    cx = (x0 + x1) / 2
    centered_text(d, cx, y0 + 22, title, font(16))
    multiline(d, cx, y0 + 46, lines, font(12))
    centered_text(d, cx, y1 - 18, f"DB: {db_name}", font(12))

def arrow(d, p1, p2, label=None, t=0.5):
    x1, y1 = p1
    x2, y2 = p2
    d.line([p1, p2], fill=BLACK, width=1)
    ang = math.atan2(y2 - y1, x2 - x1)
    L = 10
    ax1 = x2 - L * math.cos(ang - 0.4)
    ay1 = y2 - L * math.sin(ang - 0.4)
    ax2 = x2 - L * math.cos(ang + 0.4)
    ay2 = y2 - L * math.sin(ang + 0.4)
    d.polygon([(x2, y2), (ax1, ay1), (ax2, ay2)], fill=BLACK)
    if label:
        mx, my = x1 + (x2 - x1) * t, y1 + (y2 - y1) * t
        f = font(12)
        bbox = d.textbbox((0, 0), label, font=f)
        w, h = bbox[2] - bbox[0], bbox[3] - bbox[1]
        d.rectangle([mx - w/2 - 2, my - h/2 - 1, mx + w/2 + 2, my + h/2 + 3], fill=WHITE)
        d.text((mx - w/2 - bbox[0], my - h/2 - bbox[1]), label, font=f, fill=BLACK)

W, H = 1500, 1150
img = Image.new("RGB", (W, H), WHITE)
d = ImageDraw.Draw(img)

d.text((30, 20), "Online Auction Platform", font=font(22), fill=BLACK)
d.text((30, 50), "4 microservices (Java/Spring Boot), Kafka, each service has its own Postgres DB", font=font(12), fill=BLACK)

kafka_xy = (590, 420, 910, 590)
box(d, kafka_xy)
centered_text(d, 750, 445, "Apache Kafka", font(16))
d.text((610, 470), "topic: auction-events", font=font(12), fill=BLACK)
d.text((610, 495), "topic: bid-events", font=font(12), fill=BLACK)
d.text((610, 520), "topic: auction-payment-events", font=font(12), fill=BLACK)

auction_xy = (40, 100, 360, 280)
service_box(d, auction_xy, "Auction Service",
            ["POST /auctions", "producer: auction.created", "producer: auction.closed",
             "consumer: bid.placed", "(closes auctions on a timer)"], "auction_db")

bidding_xy = (1140, 100, 1460, 280)
service_box(d, bidding_xy, "Bidding Service",
            ["POST /auctions/{id}/bids", "consumer: auction.created/closed",
             "producer: bid.placed", "SELECT ... FOR UPDATE",
             "to serialize concurrent bids", "bids table partitioned by auction_id"], "bidding_db")

payment_xy = (40, 730, 360, 910)
service_box(d, payment_xy, "Payment Service",
            ["consumer: auction.closed", "producer: payment.completed"], "auction_payment_db")

notif_xy = (1140, 730, 1460, 910)
service_box(d, notif_xy, "Notification Service",
            ["consumer: bid.placed (outbid)", "consumer: payment.completed"], "auction_notification_db")

arrow(d, (260, 280), (600, 450), "auction.created")
arrow(d, (650, 480), (355, 278), "bid.placed")
arrow(d, (1240, 280), (900, 450), "auction.created")
arrow(d, (850, 480), (1145, 278), "bid.placed")
arrow(d, (620, 590), (260, 730), "auction.closed", t=0.3)
arrow(d, (60, 728), (750, 592), "payment.completed", t=0.75)
arrow(d, (880, 590), (1240, 730), "bid.placed (outbid)", t=0.3)
arrow(d, (1440, 728), (750, 592), "payment.completed", t=0.75)

d.text((30, 960), "1) Auction Service publishes auction.created  2) Bidding Service registers the auction and accepts bids,",
       font=font(12), fill=BLACK)
d.text((30, 980), "   each bid is a transaction (SELECT ... FOR UPDATE) so concurrent bids cannot both win",
       font=font(12), fill=BLACK)
d.text((30, 1000), "3) Bidding Service publishes bid.placed, Auction Service updates its display copy, Notification",
       font=font(12), fill=BLACK)
d.text((30, 1020), "   Service notifies the outbid bidder  4) Auction Service closes the auction on a timer and",
       font=font(12), fill=BLACK)
d.text((30, 1040), "   publishes auction.closed  5) Payment Service charges the winner, Notification Service tells",
       font=font(12), fill=BLACK)
d.text((30, 1060), "   both buyer and seller",
       font=font(12), fill=BLACK)

img.save(os.path.join(SCRATCH, "architecture.jpg"), "JPEG", quality=95)
print("saved", os.path.join(SCRATCH, "architecture.jpg"), img.size)
