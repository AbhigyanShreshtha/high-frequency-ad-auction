package registry

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/bidder"
)

type Loader interface {
	Load(context.Context) ([]*bidder.Bidder, error)
}

type Refresher struct {
	loader   Loader
	store    *bidder.Store
	interval time.Duration
	jitter   time.Duration
	logger   *slog.Logger
}

func NewRefresher(loader Loader, store *bidder.Store, interval, jitter time.Duration, logger *slog.Logger) *Refresher {
	return &Refresher{loader: loader, store: store, interval: interval, jitter: jitter, logger: logger}
}

func (r *Refresher) LoadOnce(ctx context.Context) error {
	items, err := r.loader.Load(ctx)
	if err != nil {
		return err
	}
	snapshot, err := bidder.BuildSnapshot(items, time.Now())
	if err != nil {
		return fmt.Errorf("build bidder snapshot: %w", err)
	}
	r.store.Store(snapshot)
	r.logger.Info("bidder snapshot loaded", "version", snapshot.Version, "bidders", len(snapshot.ByID))
	return nil
}

func (r *Refresher) Run(ctx context.Context) {
	for {
		delay := r.interval
		if r.jitter > 0 {
			delay += time.Duration(rand.Int64N(int64(r.jitter)*2+1)) - r.jitter
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if err := r.LoadOnce(ctx); err != nil {
			r.logger.Error("bidder snapshot refresh failed; retaining last known good snapshot", "error", err)
		}
	}
}
