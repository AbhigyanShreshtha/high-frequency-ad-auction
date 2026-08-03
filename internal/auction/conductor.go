package auction

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/bidder"
	"github.com/example/high-frequency-ad-auction/internal/events"
	"github.com/example/high-frequency-ad-auction/internal/model"
	"github.com/example/high-frequency-ad-auction/internal/publisher"
)

var (
	ErrNoSnapshot = errors.New("no bidder snapshot is loaded")
	ErrDurability = errors.New("auction completion event was not durably acknowledged")
)

type Config struct {
	MaxBidders   int
	KafkaReserve time.Duration
	MinCallTime  time.Duration
}

type Conductor struct {
	store     *bidder.Store
	publisher publisher.Publisher
	config    Config
	now       func() time.Time
}

func NewConductor(store *bidder.Store, pub publisher.Publisher, cfg Config) *Conductor {
	if cfg.MaxBidders <= 0 {
		cfg.MaxBidders = 20
	}
	if cfg.KafkaReserve <= 0 {
		cfg.KafkaReserve = 10 * time.Millisecond
	}
	if cfg.MinCallTime <= 0 {
		cfg.MinCallTime = 2 * time.Millisecond
	}
	return &Conductor{store: store, publisher: pub, config: cfg, now: time.Now}
}

func (c *Conductor) Run(ctx context.Context, req model.AuctionRequest) (model.AuctionOutcome, error) {
	started := c.now()
	snapshot := c.store.Load() // Exactly one immutable snapshot read per auction.
	if snapshot == nil {
		return model.AuctionOutcome{}, ErrNoSnapshot
	}
	collectionDeadline := req.Deadline.Add(-c.config.KafkaReserve)
	if collectionDeadline.Before(started.Add(c.config.MinCallTime)) {
		collectionDeadline = started
	}
	selected := bidder.Eligible(snapshot, req, c.config.MaxBidders)
	outcome := model.AuctionOutcome{InvitedBidders: len(selected), SnapshotVersion: snapshot.Version}

	callCtx, cancelCalls := context.WithDeadline(ctx, collectionDeadline)
	defer cancelCalls()
	results := make(chan model.BidResult, len(selected))
	for _, b := range selected {
		go c.callBidder(callCtx, req, b, collectionDeadline, results)
	}

	top := newTopBids(req.AuctionID, 3)
	remaining := len(selected)
	processResult := func(result model.BidResult) {
		if result.Status != model.BidTimeout {
			outcome.RespondedBidders++
		}
		if result.Status == model.BidTimeout {
			outcome.TimedOutBidders++
		}
		if result.Bid == nil || result.Bid.ReceivedAt.After(collectionDeadline) {
			return
		}
		if err := validateBid(req, result.Bid); err != nil {
			return
		}
		outcome.ValidBidders++
		top.Add(result.Bid)
	}
	timer := time.NewTimer(max(time.Until(collectionDeadline), 0))
	defer timer.Stop()
	collecting := true
	for remaining > 0 && collecting {
		select {
		case result := <-results:
			remaining--
			processResult(result)
		case <-timer.C:
			collecting = false
		case <-ctx.Done():
			return model.AuctionOutcome{}, ctx.Err()
		}
	}
	cancelCalls()
	// Drain all fan-out goroutines after cancellation. The channel is fan-out sized,
	// and Client implementations must honor context cancellation. ReceivedAt still
	// decides whether a response was on time, avoiding timer/channel race winners.
	for remaining > 0 {
		processResult(<-results)
		remaining--
	}
	outcome.Winner, outcome.TopBids = top.Result()
	outcome.Duration = c.now().Sub(started)
	event := events.NewAuctionCompleted(req, outcome, c.now())
	publishCtx, cancelPublish := context.WithDeadline(ctx, req.Deadline)
	defer cancelPublish()
	if err := c.publisher.PublishCompleted(publishCtx, event); err != nil {
		return model.AuctionOutcome{}, fmt.Errorf("%w: %v", ErrDurability, err)
	}
	return outcome, nil
}

func (c *Conductor) callBidder(ctx context.Context, req model.AuctionRequest, b *bidder.Bidder, collectionDeadline time.Time, out chan<- model.BidResult) {
	deadline := collectionDeadline
	if configured := c.now().Add(b.Timeout); configured.Before(deadline) {
		deadline = configured
	}
	callCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	request := req
	request.Deadline = deadline
	bid, err := b.Client.RequestBid(callCtx, request)
	result := model.BidResult{BidderID: b.ID, Bid: bid, Status: model.BidValid}
	if err != nil {
		result.Bid = nil
		switch {
		case errors.Is(err, bidder.ErrNoBid):
			result.Status = model.BidNoBid
		case errors.Is(err, bidder.ErrOverloaded):
			result.Status = model.BidOverloaded
		case errors.Is(err, context.DeadlineExceeded), errors.Is(callCtx.Err(), context.DeadlineExceeded):
			result.Status = model.BidTimeout
		default:
			result.Status, result.Reason = model.BidInvalid, err.Error()
		}
	} else if bid == nil {
		result.Status = model.BidInvalid
	} else if bid.ReceivedAt.After(collectionDeadline) {
		result.Status = model.BidLate
	}
	out <- result // Channel is fan-out sized, so cancellation cannot strand this goroutine.
}

func validateBid(req model.AuctionRequest, bid *model.Bid) error {
	if bid.AuctionID != req.AuctionID {
		return errors.New("auction id mismatch")
	}
	if bid.ImpressionID != req.SlotID {
		return errors.New("impression id mismatch")
	}
	if bid.BidderID == "" {
		return errors.New("bidder id is empty")
	}
	if bid.Currency != req.Currency {
		return errors.New("currency mismatch")
	}
	if bid.PriceMicros <= 0 || bid.PriceMicros < req.FloorMicros {
		return errors.New("bid is below floor")
	}
	if bid.CreativeID == "" || bid.Markup == "" {
		return errors.New("creative metadata is incomplete")
	}
	return nil
}

type topBids struct {
	auctionID string
	capacity  int
	bids      []*model.Bid
}

func newTopBids(auctionID string, capacity int) *topBids {
	return &topBids{auctionID: auctionID, capacity: capacity}
}

func (t *topBids) Add(b *model.Bid) {
	index := sort.Search(len(t.bids), func(i int) bool { return t.better(b, t.bids[i]) })
	if index >= t.capacity {
		return
	}
	t.bids = append(t.bids, nil)
	copy(t.bids[index+1:], t.bids[index:])
	t.bids[index] = b
	if len(t.bids) > t.capacity {
		t.bids = t.bids[:t.capacity]
	}
}

func (t *topBids) better(a, b *model.Bid) bool {
	if a.PriceMicros != b.PriceMicros {
		return a.PriceMicros > b.PriceMicros
	}
	ah := sha256.Sum256([]byte(t.auctionID + a.BidderID))
	bh := sha256.Sum256([]byte(t.auctionID + b.BidderID))
	return string(ah[:]) < string(bh[:])
}

func (t *topBids) Result() (*model.Bid, []model.RankedBid) {
	ranked := make([]model.RankedBid, len(t.bids))
	for i, b := range t.bids {
		ranked[i] = model.RankedBid{Rank: i + 1, BidderID: b.BidderID, PriceMicros: b.PriceMicros, ResponseMicros: b.ResponseTime.Microseconds()}
	}
	if len(t.bids) == 0 {
		return nil, ranked
	}
	return t.bids[0], ranked
}
