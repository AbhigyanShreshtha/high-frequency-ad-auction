package model

import "time"

type AdFormat string

const (
	FormatBanner AdFormat = "banner"
	FormatVideo  AdFormat = "video"
	FormatNative AdFormat = "native"
)

type AuctionRequest struct {
	AuctionID   string
	PublisherID string
	SlotID      string
	Format      AdFormat
	Width       int
	Height      int
	Country     string
	Currency    string
	FloorMicros int64
	Deadline    time.Time
}

type Bid struct {
	AuctionID    string
	BidderID     string
	ImpressionID string
	CampaignID   string
	CreativeID   string
	Markup       string
	Currency     string
	PriceMicros  int64
	ReceivedAt   time.Time
	ResponseTime time.Duration
}

type BidStatus string

const (
	BidValid         BidStatus = "valid_bid"
	BidNoBid         BidStatus = "no_bid"
	BidTimeout       BidStatus = "timeout"
	BidLate          BidStatus = "late_response"
	BidInvalid       BidStatus = "invalid_response"
	BidInternalError BidStatus = "internal_error"
	BidOverloaded    BidStatus = "local_overload"
)

type BidResult struct {
	BidderID string
	Bid      *Bid
	Status   BidStatus
	Reason   string
}

type RankedBid struct {
	Rank           int    `json:"rank"`
	BidderID       string `json:"bidder_id"`
	PriceMicros    int64  `json:"price_micros"`
	ResponseMicros int64  `json:"response_micros"`
}

type AuctionOutcome struct {
	Winner           *Bid
	TopBids          []RankedBid
	InvitedBidders   int
	RespondedBidders int
	ValidBidders     int
	TimedOutBidders  int
	SnapshotVersion  uint64
	Duration         time.Duration
}
