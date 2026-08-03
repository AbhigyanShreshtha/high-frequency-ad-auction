package publisher

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/example/high-frequency-ad-auction/internal/events"
)

var ErrUnavailable = errors.New("durable event publisher unavailable")

type Publisher interface {
	PublishCompleted(context.Context, events.AuctionCompleted) error
	Ping(context.Context) error
	Close()
}

type Memory struct {
	Events []events.AuctionCompleted
	Err    error
}

func (m *Memory) PublishCompleted(_ context.Context, e events.AuctionCompleted) error {
	if m.Err != nil {
		return m.Err
	}
	m.Events = append(m.Events, e)
	return nil
}
func (m *Memory) Ping(context.Context) error { return m.Err }
func (m *Memory) Close()                     {}

func Marshal(e events.AuctionCompleted) ([]byte, error) { return json.Marshal(e) }
