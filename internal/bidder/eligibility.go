package bidder

import (
	"crypto/sha256"
	"sort"

	"github.com/example/high-frequency-ad-auction/internal/model"
)

func Eligible(snapshot *Snapshot, req model.AuctionRequest, limit int) []*Bidder {
	if snapshot == nil || limit <= 0 {
		return nil
	}
	candidates := snapshot.ByFormat[req.Format]
	eligible := make([]*Bidder, 0, min(len(candidates), limit))
	for _, b := range candidates {
		if _, ok := b.SupportedCountries[req.Country]; !ok {
			continue
		}
		if _, blocked := b.BlockedPublishers[req.PublisherID]; blocked {
			continue
		}
		if len(b.AllowedPublishers) > 0 {
			if _, allowed := b.AllowedPublishers[req.PublisherID]; !allowed {
				continue
			}
		}
		eligible = append(eligible, b)
	}
	// Priority is primary; stable per-auction hashing distributes equal-priority traffic.
	sort.Slice(eligible, func(i, j int) bool {
		if eligible[i].Priority != eligible[j].Priority {
			return eligible[i].Priority > eligible[j].Priority
		}
		ih := sha256.Sum256([]byte(req.AuctionID + eligible[i].ID))
		jh := sha256.Sum256([]byte(req.AuctionID + eligible[j].ID))
		return string(ih[:]) < string(jh[:])
	})
	if len(eligible) > limit {
		eligible = eligible[:limit]
	}
	return eligible
}
