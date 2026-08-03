package bidder

import (
	"context"
	"testing"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/model"
)

type noopClient struct{}

func (noopClient) RequestBid(context.Context, model.AuctionRequest) (*model.Bid, error) {
	return nil, ErrNoBid
}

func TestEligibilityFiltersAndCapsDeterministically(t *testing.T) {
	bidders := []*Bidder{
		configured("a", []string{"IN"}, nil, nil, 0),
		configured("b", []string{"US"}, nil, nil, 0),
		configured("c", []string{"IN"}, []string{"publisher"}, nil, 1),
		configured("d", []string{"IN"}, nil, []string{"publisher"}, 10),
	}
	snapshot, err := BuildSnapshot(bidders, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	req := model.AuctionRequest{AuctionID: "x", PublisherID: "publisher", Format: model.FormatBanner, Country: "IN"}
	first := Eligible(snapshot, req, 2)
	second := Eligible(snapshot, req, 2)
	if len(first) != 2 || first[0].ID != "c" {
		t.Fatalf("eligible = %#v", ids(first))
	}
	if ids(first)[0] != ids(second)[0] || ids(first)[1] != ids(second)[1] {
		t.Fatal("eligibility is not deterministic")
	}
}

func TestInvalidRefreshCannotReplaceActiveSnapshot(t *testing.T) {
	valid, err := BuildSnapshot([]*Bidder{configured("a", []string{"IN"}, nil, nil, 0)}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	store := &Store{}
	store.Store(valid)
	invalid := configured("bad", []string{"IN"}, nil, nil, 0)
	invalid.Timeout = 0
	if _, err := BuildSnapshot([]*Bidder{invalid}, time.Now()); err == nil {
		t.Fatal("expected validation error")
	}
	if store.Load() != valid {
		t.Fatal("active snapshot changed")
	}
}

func configured(id string, countries, allowed, blocked []string, priority int) *Bidder {
	return &Bidder{ID: id, Name: id, EndpointURL: "http://example.invalid/bid", Enabled: true,
		SupportedFormats: FormatSet([]string{"banner"}), SupportedCountries: Set(countries),
		AllowedPublishers: Set(allowed), BlockedPublishers: Set(blocked), MaxQPS: 100, MaxInFlight: 10,
		Timeout: 50 * time.Millisecond, Priority: priority, ConfigVersion: 1, Client: noopClient{}}
}
func ids(items []*Bidder) []string {
	out := make([]string, len(items))
	for i, b := range items {
		out[i] = b.ID
	}
	return out
}
