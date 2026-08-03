package auction

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/bidder"
	"github.com/example/high-frequency-ad-auction/internal/model"
	"github.com/example/high-frequency-ad-auction/internal/publisher"
)

type clientFunc func(context.Context, model.AuctionRequest) (*model.Bid, error)

func (f clientFunc) RequestBid(ctx context.Context, req model.AuctionRequest) (*model.Bid, error) {
	return f(ctx, req)
}

func TestConductorSelectsTopThreeAndEnforcesFloor(t *testing.T) {
	now := time.Now()
	store := buildStore(t, now,
		fakeBidder("b1", 2_000_000, now), fakeBidder("b2", 4_000_000, now),
		fakeBidder("b3", 3_000_000, now), fakeBidder("below-floor", 500_000, now))
	pub := &publisher.Memory{}
	c := NewConductor(store, pub, Config{MaxBidders: 20, KafkaReserve: 5 * time.Millisecond})
	req := request(now, 1_000_000)
	out, err := c.Run(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if out.Winner == nil || out.Winner.BidderID != "b2" {
		t.Fatalf("winner = %#v", out.Winner)
	}
	if out.ValidBidders != 3 {
		t.Fatalf("valid bidders = %d, want 3", out.ValidBidders)
	}
	if len(out.TopBids) != 3 || out.TopBids[1].BidderID != "b3" || out.TopBids[2].BidderID != "b1" {
		t.Fatalf("unexpected top bids: %#v", out.TopBids)
	}
	if len(pub.Events) != 1 || pub.Events[0].WinnerID != "b2" {
		t.Fatalf("event not published: %#v", pub.Events)
	}
}

func TestConductorIgnoresLateBid(t *testing.T) {
	now := time.Now()
	b := fakeBidder("late", 9_000_000, now.Add(time.Second))
	store := buildStore(t, now, b)
	pub := &publisher.Memory{}
	c := NewConductor(store, pub, Config{KafkaReserve: 5 * time.Millisecond})
	out, err := c.Run(context.Background(), request(now, 0))
	if err != nil {
		t.Fatal(err)
	}
	if out.Winner != nil || out.ValidBidders != 0 {
		t.Fatalf("late bid won: %#v", out)
	}
}

func TestConductorDoesNotReturnWinnerWhenPublishFails(t *testing.T) {
	now := time.Now()
	store := buildStore(t, now, fakeBidder("b1", 2_000_000, now))
	c := NewConductor(store, &publisher.Memory{Err: errors.New("kafka unavailable")}, Config{KafkaReserve: 5 * time.Millisecond})
	out, err := c.Run(context.Background(), request(now, 0))
	if !errors.Is(err, ErrDurability) {
		t.Fatalf("error = %v", err)
	}
	if out.Winner != nil {
		t.Fatalf("winner returned after publication failure: %#v", out.Winner)
	}
}

func TestTopBidsTieBreakingIsIndependentOfArrivalOrder(t *testing.T) {
	a := &model.Bid{BidderID: "a", PriceMicros: 100}
	b := &model.Bid{BidderID: "b", PriceMicros: 100}
	first := newTopBids("auction", 3)
	first.Add(a)
	first.Add(b)
	second := newTopBids("auction", 3)
	second.Add(b)
	second.Add(a)
	w1, _ := first.Result()
	w2, _ := second.Result()
	if w1.BidderID != w2.BidderID {
		t.Fatalf("tie depends on arrival order: %s vs %s", w1.BidderID, w2.BidderID)
	}
}

func request(now time.Time, floor int64) model.AuctionRequest {
	return model.AuctionRequest{AuctionID: "auction", PublisherID: "publisher", SlotID: "imp",
		Format: model.FormatBanner, Width: 300, Height: 250, Country: "IN", Currency: "USD",
		FloorMicros: floor, Deadline: now.Add(100 * time.Millisecond)}
}

func fakeBidder(id string, price int64, received time.Time) *bidder.Bidder {
	return &bidder.Bidder{ID: id, Name: id, EndpointURL: "http://bidder.invalid/bid", Enabled: true,
		SupportedFormats: bidder.FormatSet([]string{"banner"}), SupportedCountries: bidder.Set([]string{"IN"}),
		AllowedPublishers: map[string]struct{}{}, BlockedPublishers: map[string]struct{}{}, MaxQPS: 100,
		MaxInFlight: 10, Timeout: 50 * time.Millisecond, ConfigVersion: 1,
		Client: clientFunc(func(context.Context, model.AuctionRequest) (*model.Bid, error) {
			return &model.Bid{AuctionID: "auction", BidderID: id, ImpressionID: "imp", CreativeID: "creative-" + id,
				Markup: "<div>ad</div>", Currency: "USD", PriceMicros: price, ReceivedAt: received, ResponseTime: time.Millisecond}, nil
		})}
}

func buildStore(t *testing.T, now time.Time, bidders ...*bidder.Bidder) *bidder.Store {
	t.Helper()
	snapshot, err := bidder.BuildSnapshot(bidders, now)
	if err != nil {
		t.Fatal(err)
	}
	store := &bidder.Store{}
	store.Store(snapshot)
	return store
}
