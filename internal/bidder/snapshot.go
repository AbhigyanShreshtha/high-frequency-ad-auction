package bidder

import (
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/model"
)

type Bidder struct {
	ID                 string
	Name               string
	EndpointURL        string
	Enabled            bool
	SupportedFormats   map[model.AdFormat]struct{}
	SupportedCountries map[string]struct{}
	AllowedPublishers  map[string]struct{}
	BlockedPublishers  map[string]struct{}
	MaxQPS             int
	MaxInFlight        int
	Timeout            time.Duration
	Priority           int
	ConfigVersion      uint64
	Client             Client
}

type Snapshot struct {
	Version     uint64
	LoadedAt    time.Time
	ByID        map[string]*Bidder
	ByFormat    map[model.AdFormat][]*Bidder
	ByCountry   map[string][]*Bidder
	ByPublisher map[string][]*Bidder
}

type Store struct{ current atomic.Pointer[Snapshot] }

func (s *Store) Load() *Snapshot          { return s.current.Load() }
func (s *Store) Store(snapshot *Snapshot) { s.current.Store(snapshot) }

func BuildSnapshot(items []*Bidder, loadedAt time.Time) (*Snapshot, error) {
	if len(items) == 0 {
		return nil, errors.New("bidder snapshot is empty")
	}
	s := &Snapshot{
		LoadedAt: loadedAt.UTC(), ByID: make(map[string]*Bidder, len(items)),
		ByFormat: make(map[model.AdFormat][]*Bidder), ByCountry: make(map[string][]*Bidder),
		ByPublisher: make(map[string][]*Bidder),
	}
	for _, b := range items {
		if err := Validate(b); err != nil {
			return nil, err
		}
		if _, exists := s.ByID[b.ID]; exists {
			return nil, fmt.Errorf("duplicate bidder id %q", b.ID)
		}
		s.ByID[b.ID] = b
		if b.ConfigVersion > s.Version {
			s.Version = b.ConfigVersion
		}
		if !b.Enabled {
			continue
		}
		for f := range b.SupportedFormats {
			s.ByFormat[f] = append(s.ByFormat[f], b)
		}
		for c := range b.SupportedCountries {
			s.ByCountry[c] = append(s.ByCountry[c], b)
		}
		for p := range b.AllowedPublishers {
			s.ByPublisher[p] = append(s.ByPublisher[p], b)
		}
	}
	for _, list := range s.ByFormat {
		sortBidders(list)
	}
	for _, list := range s.ByCountry {
		sortBidders(list)
	}
	for _, list := range s.ByPublisher {
		sortBidders(list)
	}
	return s, nil
}

func Validate(b *Bidder) error {
	if b == nil {
		return errors.New("nil bidder")
	}
	if strings.TrimSpace(b.ID) == "" {
		return errors.New("bidder id is required")
	}
	u, err := url.Parse(b.EndpointURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("bidder %s has invalid endpoint URL", b.ID)
	}
	if b.Timeout <= 0 {
		return fmt.Errorf("bidder %s timeout must be positive", b.ID)
	}
	if b.MaxQPS <= 0 {
		return fmt.Errorf("bidder %s max QPS must be positive", b.ID)
	}
	if b.MaxInFlight <= 0 {
		return fmt.Errorf("bidder %s max in-flight must be positive", b.ID)
	}
	if len(b.SupportedFormats) == 0 {
		return fmt.Errorf("bidder %s supports no formats", b.ID)
	}
	if len(b.SupportedCountries) == 0 {
		return fmt.Errorf("bidder %s supports no countries", b.ID)
	}
	if b.Client == nil {
		return fmt.Errorf("bidder %s has no client", b.ID)
	}
	return nil
}

func sortBidders(items []*Bidder) {
	sort.Slice(items, func(i, j int) bool {
		if items[i].Priority != items[j].Priority {
			return items[i].Priority > items[j].Priority
		}
		return items[i].ID < items[j].ID
	})
}

func Set(values []string) map[string]struct{} {
	result := make(map[string]struct{}, len(values))
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v != "" {
			result[v] = struct{}{}
		}
	}
	return result
}

func UpperSet(values []string) map[string]struct{} {
	result := make(map[string]struct{}, len(values))
	for _, v := range values {
		v = strings.ToUpper(strings.TrimSpace(v))
		if v != "" {
			result[v] = struct{}{}
		}
	}
	return result
}

func FormatSet(values []string) map[model.AdFormat]struct{} {
	result := make(map[model.AdFormat]struct{}, len(values))
	for _, v := range values {
		result[model.AdFormat(strings.ToLower(strings.TrimSpace(v)))] = struct{}{}
	}
	return result
}
