package events

import (
	"crypto/rand"
	"encoding/hex"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/model"
)

type AuctionCompleted struct {
	SchemaVersion         uint64            `json:"schema_version"`
	EventID               string            `json:"event_id"`
	EventTime             time.Time         `json:"event_time"`
	AuctionID             string            `json:"auction_id"`
	PublisherID           string            `json:"publisher_id"`
	AdSlotID              string            `json:"ad_slot_id"`
	Country               string            `json:"country"`
	AdFormat              model.AdFormat    `json:"ad_format"`
	FloorPriceMicros      int64             `json:"floor_price_micros"`
	WinnerID              string            `json:"winner_id,omitempty"`
	WinningPriceMicros    int64             `json:"winning_price_micros"`
	InvitedBidders        int               `json:"invited_bidders"`
	RespondedBidders      int               `json:"responded_bidders"`
	ValidBidders          int               `json:"valid_bidders"`
	TimedOutBidders       int               `json:"timed_out_bidders"`
	AuctionDurationMicros int64             `json:"auction_duration_micros"`
	SnapshotVersion       uint64            `json:"snapshot_version"`
	TopBids               []model.RankedBid `json:"top_bids"`
}

func NewAuctionCompleted(req model.AuctionRequest, outcome model.AuctionOutcome, now time.Time) AuctionCompleted {
	e := AuctionCompleted{
		SchemaVersion: 1, EventID: newEventID(), EventTime: now.UTC(),
		AuctionID: req.AuctionID, PublisherID: req.PublisherID, AdSlotID: req.SlotID,
		Country: req.Country, AdFormat: req.Format, FloorPriceMicros: req.FloorMicros,
		InvitedBidders: outcome.InvitedBidders, RespondedBidders: outcome.RespondedBidders,
		ValidBidders: outcome.ValidBidders, TimedOutBidders: outcome.TimedOutBidders,
		AuctionDurationMicros: outcome.Duration.Microseconds(), SnapshotVersion: outcome.SnapshotVersion,
		TopBids: outcome.TopBids,
	}
	if outcome.Winner != nil {
		e.WinnerID = outcome.Winner.BidderID
		e.WinningPriceMicros = outcome.Winner.PriceMicros
	}
	return e
}

func newEventID() string {
	// Random 128-bit stable identifier. UUID textual shape is not required by Kafka;
	// the analytics schema may parse this canonical lowercase hex value.
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("crypto/rand unavailable: " + err.Error())
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	s := hex.EncodeToString(b[:])
	return s[0:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:]
}
