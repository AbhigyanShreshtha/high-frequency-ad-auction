package bidder

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/model"
)

var (
	ErrNoBid      = errors.New("bidder returned no bid")
	ErrOverloaded = errors.New("bidder locally overloaded")
)

type Client interface {
	RequestBid(context.Context, model.AuctionRequest) (*model.Bid, error)
}

type HTTPClient struct {
	bidderID string
	endpoint string
	http     *http.Client
	limiter  *runtimeLimiter
}

type wireRequest struct {
	ID     string           `json:"id"`
	Imp    []wireImpression `json:"imp"`
	TMax   int64            `json:"tmax"`
	Site   *wireSite        `json:"site,omitempty"`
	Device *wireDevice      `json:"device,omitempty"`
	Cur    []string         `json:"cur,omitempty"`
}
type wireImpression struct {
	ID          string      `json:"id"`
	Banner      *wireBanner `json:"banner,omitempty"`
	BidFloor    float64     `json:"bidfloor,omitempty"`
	BidFloorCur string      `json:"bidfloorcur,omitempty"`
}
type wireBanner struct {
	W int `json:"w"`
	H int `json:"h"`
}
type wireSite struct {
	Publisher wirePublisher `json:"publisher"`
}
type wirePublisher struct {
	ID string `json:"id"`
}
type wireDevice struct {
	Geo wireGeo `json:"geo"`
}
type wireGeo struct {
	Country string `json:"country"`
}
type wireResponse struct {
	ID      string `json:"id"`
	Cur     string `json:"cur"`
	SeatBid []struct {
		Seat string `json:"seat"`
		Bid  []struct {
			ID    string  `json:"id"`
			ImpID string  `json:"impid"`
			Price float64 `json:"price"`
			Adm   string  `json:"adm"`
			CrID  string  `json:"crid"`
			CID   string  `json:"cid"`
		} `json:"bid"`
	} `json:"seatbid"`
}

func NewHTTPClient(id, endpoint string, maxQPS, maxInFlight int, transport *http.Transport) *HTTPClient {
	return &HTTPClient{
		bidderID: id, endpoint: endpoint,
		http:    &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		limiter: newRuntimeLimiter(maxQPS, maxInFlight),
	}
}

func (c *HTTPClient) RequestBid(ctx context.Context, req model.AuctionRequest) (*model.Bid, error) {
	release, ok := c.limiter.acquire(time.Now())
	if !ok {
		return nil, ErrOverloaded
	}
	defer release()
	started := time.Now()
	remaining := time.Until(req.Deadline)
	if remaining <= 0 {
		return nil, context.DeadlineExceeded
	}
	wreq := wireRequest{ID: req.AuctionID, TMax: remaining.Milliseconds(), Cur: []string{req.Currency},
		Imp:  []wireImpression{{ID: req.SlotID, BidFloor: float64(req.FloorMicros) / 1_000_000, BidFloorCur: req.Currency}},
		Site: &wireSite{Publisher: wirePublisher{ID: req.PublisherID}}, Device: &wireDevice{Geo: wireGeo{Country: req.Country}}}
	if req.Format == model.FormatBanner {
		wreq.Imp[0].Banner = &wireBanner{W: req.Width, H: req.Height}
	}
	body, err := json.Marshal(wreq)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(httpReq)
	if err != nil {
		c.limiter.observe(false, time.Now())
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		c.limiter.observe(true, time.Now())
		return nil, ErrNoBid
	}
	if resp.StatusCode != http.StatusOK {
		c.limiter.observe(false, time.Now())
		return nil, fmt.Errorf("bidder HTTP status %d", resp.StatusCode)
	}
	responseBody, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024+1))
	if err != nil {
		c.limiter.observe(false, time.Now())
		return nil, fmt.Errorf("read bidder response: %w", err)
	}
	if len(responseBody) > 64*1024 {
		c.limiter.observe(false, time.Now())
		return nil, errors.New("bidder response exceeds 64 KiB")
	}
	decoded := wireResponse{}
	dec := json.NewDecoder(bytes.NewReader(responseBody))
	if err := dec.Decode(&decoded); err != nil {
		c.limiter.observe(false, time.Now())
		return nil, fmt.Errorf("decode bidder response: %w", err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		c.limiter.observe(false, time.Now())
		return nil, errors.New("bidder response must contain one JSON object")
	}
	if decoded.ID != req.AuctionID {
		return nil, errors.New("auction id mismatch")
	}
	cur := decoded.Cur
	if cur == "" {
		cur = "USD"
	}
	if cur != req.Currency {
		return nil, errors.New("unsupported bid currency")
	}
	var best *model.Bid
	for _, seat := range decoded.SeatBid {
		if seat.Seat != "" && seat.Seat != c.bidderID {
			continue
		}
		for _, b := range seat.Bid {
			if b.ImpID != req.SlotID || math.IsNaN(b.Price) || math.IsInf(b.Price, 0) || b.Price <= 0 ||
				b.Price > float64(math.MaxInt64)/1_000_000 || b.CrID == "" || b.Adm == "" {
				continue
			}
			candidate := &model.Bid{AuctionID: decoded.ID, BidderID: c.bidderID, ImpressionID: b.ImpID,
				CampaignID: b.CID, CreativeID: b.CrID, Markup: b.Adm, Currency: cur,
				PriceMicros: int64(math.Round(b.Price * 1_000_000)), ReceivedAt: time.Now(), ResponseTime: time.Since(started)}
			if best == nil || candidate.PriceMicros > best.PriceMicros {
				best = candidate
			}
		}
	}
	if best == nil {
		if len(decoded.SeatBid) == 0 {
			c.limiter.observe(true, time.Now())
			return nil, ErrNoBid
		}
		c.limiter.observe(false, time.Now())
		return nil, errors.New("bidder response contains no valid bid")
	}
	c.limiter.observe(true, time.Now())
	return best, nil
}

// runtimeLimiter combines a token bucket, bounded concurrency and a small
// consecutive-failure circuit breaker. It intentionally lives outside snapshots.
type runtimeLimiter struct {
	mu        sync.Mutex
	maxQPS    float64
	tokens    float64
	last      time.Time
	inFlight  chan struct{}
	failures  int
	openUntil time.Time
}

func newRuntimeLimiter(maxQPS, maxInFlight int) *runtimeLimiter {
	now := time.Now()
	return &runtimeLimiter{maxQPS: float64(maxQPS), tokens: float64(maxQPS), last: now, inFlight: make(chan struct{}, maxInFlight)}
}

func (l *runtimeLimiter) acquire(now time.Time) (func(), bool) {
	l.mu.Lock()
	if now.Before(l.openUntil) {
		l.mu.Unlock()
		return nil, false
	}
	elapsed := now.Sub(l.last).Seconds()
	l.tokens = math.Min(l.maxQPS, l.tokens+elapsed*l.maxQPS)
	l.last = now
	if l.tokens < 1 {
		l.mu.Unlock()
		return nil, false
	}
	l.tokens--
	l.mu.Unlock()
	select {
	case l.inFlight <- struct{}{}:
		return func() { <-l.inFlight }, true
	default:
		return nil, false
	}
}

func (l *runtimeLimiter) observe(success bool, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if success {
		l.failures = 0
		return
	}
	l.failures++
	if l.failures >= 5 {
		l.openUntil = now.Add(30 * time.Second)
		l.failures = 0
	}
}
