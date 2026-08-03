package server

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/auction"
	"github.com/example/high-frequency-ad-auction/internal/openrtb"
)

type Config struct {
	MaxInFlight int
	Deadlines   openrtb.DeadlineConfig
}

type Server struct {
	conductor *auction.Conductor
	logger    *slog.Logger
	config    Config
	semaphore chan struct{}
	ready     func() bool
	accepting atomic.Bool
	requests  atomic.Uint64
	loadShed  atomic.Uint64
	noBid     atomic.Uint64
	errors    atomic.Uint64
	inFlight  atomic.Int64
}

func New(conductor *auction.Conductor, logger *slog.Logger, cfg Config, ready func() bool) *Server {
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = 1_000
	}
	s := &Server{conductor: conductor, logger: logger, config: cfg, semaphore: make(chan struct{}, cfg.MaxInFlight), ready: ready}
	s.accepting.Store(true)
	return s
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /openrtb2/auction", s.handleAuction)
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /health/ready", s.handleReady)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	return mux
}

func (s *Server) StopAccepting() { s.accepting.Store(false) }

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	if !s.accepting.Load() || !s.ready() {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleAuction(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	if !s.accepting.Load() || !s.ready() {
		s.errors.Add(1)
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	select {
	case s.semaphore <- struct{}{}:
		defer func() { <-s.semaphore; s.inFlight.Add(-1) }()
		s.inFlight.Add(1)
	default:
		s.loadShed.Add(1)
		w.Header().Set("Retry-After", "1")
		http.Error(w, "auction capacity exhausted", http.StatusServiceUnavailable)
		return
	}
	req, err := openrtb.Decode(r, time.Now(), s.config.Deadlines)
	if err != nil {
		s.errors.Add(1)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	outcome, err := s.conductor.Run(r.Context(), req)
	if err != nil {
		s.errors.Add(1)
		status := http.StatusServiceUnavailable
		if !errors.Is(err, auction.ErrDurability) && !errors.Is(err, auction.ErrNoSnapshot) {
			status = http.StatusInternalServerError
		}
		s.logger.Error("auction failed", "auction_id", req.AuctionID, "error", err)
		http.Error(w, "auction unavailable", status)
		return
	}
	if outcome.Winner == nil {
		s.noBid.Add(1)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(openrtb.WinnerResponse(req, outcome.Winner)); err != nil {
		s.logger.Error("write auction response", "auction_id", req.AuctionID, "error", err)
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte(
		"# TYPE auction_requests_total counter\nauction_requests_total " + itoa(s.requests.Load()) + "\n" +
			"# TYPE auction_load_shed_total counter\nauction_load_shed_total " + itoa(s.loadShed.Load()) + "\n" +
			"# TYPE auction_no_bid_total counter\nauction_no_bid_total " + itoa(s.noBid.Load()) + "\n" +
			"# TYPE auction_errors_total counter\nauction_errors_total " + itoa(s.errors.Load()) + "\n" +
			"# TYPE auction_in_flight gauge\nauction_in_flight " + i64toa(s.inFlight.Load()) + "\n"))
}

func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}
func i64toa(v int64) string {
	if v < 0 {
		return "-" + itoa(uint64(-v))
	}
	return itoa(uint64(v))
}
