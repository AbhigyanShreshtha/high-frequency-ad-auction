package openrtb

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/model"
)

const MaxBodyBytes int64 = 64 * 1024

var ErrInvalidRequest = errors.New("invalid OpenRTB request")

type Request struct {
	ID   string `json:"id"`
	TMax int64  `json:"tmax,omitempty"`
	Imp  []struct {
		ID          string  `json:"id"`
		TagID       string  `json:"tagid,omitempty"`
		BidFloor    float64 `json:"bidfloor,omitempty"`
		BidFloorCur string  `json:"bidfloorcur,omitempty"`
		Banner      *struct {
			W int `json:"w"`
			H int `json:"h"`
		} `json:"banner,omitempty"`
		Video  json.RawMessage `json:"video,omitempty"`
		Native json.RawMessage `json:"native,omitempty"`
	} `json:"imp"`
	Site *struct {
		Publisher struct {
			ID string `json:"id"`
		} `json:"publisher"`
	} `json:"site,omitempty"`
	App *struct {
		Publisher struct {
			ID string `json:"id"`
		} `json:"publisher"`
	} `json:"app,omitempty"`
	Device *struct {
		Geo struct {
			Country string `json:"country"`
		} `json:"geo"`
	} `json:"device,omitempty"`
	Cur []string `json:"cur,omitempty"`
}

type Response struct {
	ID      string    `json:"id"`
	Cur     string    `json:"cur"`
	SeatBid []SeatBid `json:"seatbid"`
}
type SeatBid struct {
	Seat string        `json:"seat"`
	Bid  []ResponseBid `json:"bid"`
}
type ResponseBid struct {
	ID    string  `json:"id"`
	ImpID string  `json:"impid"`
	Price float64 `json:"price"`
	Adm   string  `json:"adm"`
	CrID  string  `json:"crid"`
	CID   string  `json:"cid,omitempty"`
}

type DeadlineConfig struct{ Default, Min, Max time.Duration }

func Decode(r *http.Request, now time.Time, cfg DeadlineConfig) (model.AuctionRequest, error) {
	mediaType := strings.ToLower(strings.TrimSpace(strings.Split(r.Header.Get("Content-Type"), ";")[0]))
	if mediaType != "application/json" {
		return model.AuctionRequest{}, fmt.Errorf("%w: content type must be application/json", ErrInvalidRequest)
	}
	limited := io.LimitReader(r.Body, MaxBodyBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		return model.AuctionRequest{}, fmt.Errorf("%w: read body", ErrInvalidRequest)
	}
	if int64(len(body)) > MaxBodyBytes {
		return model.AuctionRequest{}, fmt.Errorf("%w: body exceeds %d bytes", ErrInvalidRequest, MaxBodyBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	var wire Request
	if err := dec.Decode(&wire); err != nil {
		return model.AuctionRequest{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return model.AuctionRequest{}, fmt.Errorf("%w: body must contain one JSON object", ErrInvalidRequest)
	}
	if wire.ID == "" || len(wire.Imp) != 1 || wire.Imp[0].ID == "" {
		return model.AuctionRequest{}, fmt.Errorf("%w: exactly one identified impression is required", ErrInvalidRequest)
	}
	imp := wire.Imp[0]
	format := model.AdFormat("")
	width, height := 0, 0
	switch {
	case imp.Banner != nil:
		format, width, height = model.FormatBanner, imp.Banner.W, imp.Banner.H
		if width <= 0 || height <= 0 {
			return model.AuctionRequest{}, fmt.Errorf("%w: banner dimensions are required", ErrInvalidRequest)
		}
	case len(imp.Video) > 0:
		format = model.FormatVideo
	case len(imp.Native) > 0:
		format = model.FormatNative
	default:
		return model.AuctionRequest{}, fmt.Errorf("%w: unsupported impression format", ErrInvalidRequest)
	}
	publisherID := ""
	if wire.Site != nil {
		publisherID = wire.Site.Publisher.ID
	}
	if publisherID == "" && wire.App != nil {
		publisherID = wire.App.Publisher.ID
	}
	if publisherID == "" {
		return model.AuctionRequest{}, fmt.Errorf("%w: publisher id is required", ErrInvalidRequest)
	}
	country := ""
	if wire.Device != nil {
		country = strings.ToUpper(wire.Device.Geo.Country)
	}
	if country == "" {
		return model.AuctionRequest{}, fmt.Errorf("%w: device country is required", ErrInvalidRequest)
	}
	currency := "USD"
	if len(wire.Cur) > 0 {
		currency = strings.ToUpper(wire.Cur[0])
	}
	if imp.BidFloorCur != "" && strings.ToUpper(imp.BidFloorCur) != currency {
		return model.AuctionRequest{}, fmt.Errorf("%w: floor currency does not match request currency", ErrInvalidRequest)
	}
	if math.IsNaN(imp.BidFloor) || math.IsInf(imp.BidFloor, 0) || imp.BidFloor < 0 || imp.BidFloor > float64(math.MaxInt64)/1_000_000 {
		return model.AuctionRequest{}, fmt.Errorf("%w: invalid bid floor", ErrInvalidRequest)
	}
	deadline := cfg.Default
	if wire.TMax > 0 {
		deadline = time.Duration(wire.TMax) * time.Millisecond
	}
	if deadline < cfg.Min {
		deadline = cfg.Min
	}
	if deadline > cfg.Max {
		deadline = cfg.Max
	}
	slotID := imp.ID
	return model.AuctionRequest{AuctionID: wire.ID, PublisherID: publisherID, SlotID: slotID,
		Format: format, Width: width, Height: height, Country: country, Currency: currency,
		FloorMicros: int64(math.Round(imp.BidFloor * 1_000_000)), Deadline: now.Add(deadline)}, nil
}

func WinnerResponse(req model.AuctionRequest, bid *model.Bid) Response {
	return Response{ID: req.AuctionID, Cur: bid.Currency, SeatBid: []SeatBid{{Seat: bid.BidderID, Bid: []ResponseBid{{
		ID: bid.CreativeID, ImpID: bid.ImpressionID, Price: float64(bid.PriceMicros) / 1_000_000,
		Adm: bid.Markup, CrID: bid.CreativeID, CID: bid.CampaignID,
	}}}}}
}
