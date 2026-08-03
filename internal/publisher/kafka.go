package publisher

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/events"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Kafka struct {
	client *kgo.Client
	topic  string
}

func NewKafka(brokers []string, topic, clientID string, tlsConfig *tls.Config) (*Kafka, error) {
	options := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(clientID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Idempotent writes are enabled by default in franz-go. Do not disable them.
		kgo.ProducerLinger(time.Millisecond),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RecordRetries(1),
	}
	if tlsConfig != nil {
		options = append(options, kgo.DialTLSConfig(tlsConfig))
	}
	c, err := kgo.NewClient(options...)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return &Kafka{client: c, topic: topic}, nil
}

func (k *Kafka) Ping(ctx context.Context) error {
	if err := k.client.Ping(ctx); err != nil {
		return fmt.Errorf("ping kafka: %w", err)
	}
	return nil
}

func (k *Kafka) PublishCompleted(ctx context.Context, event events.AuctionCompleted) error {
	value, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal completion event: %w", err)
	}
	record := &kgo.Record{Topic: k.topic, Key: []byte(event.AuctionID), Value: value}
	if err := k.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish completion event: %w", err)
	}
	return nil
}

func (k *Kafka) Close() { k.client.Close() }
