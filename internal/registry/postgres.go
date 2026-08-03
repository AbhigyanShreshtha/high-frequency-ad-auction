package registry

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/example/high-frequency-ad-auction/internal/bidder"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Postgres struct {
	pool    *pgxpool.Pool
	clients *ClientFactory
}

func NewPostgres(ctx context.Context, databaseURL string, clients *ClientFactory) (*Postgres, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database URL: %w", err)
	}
	config.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}
	return &Postgres{pool: pool, clients: clients}, nil
}

func (p *Postgres) Close() { p.pool.Close() }

func (p *Postgres) Load(ctx context.Context) ([]*bidder.Bidder, error) {
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("begin bidder snapshot transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, `
		SELECT bidder_id::text, name, endpoint_url, enabled, supported_formats,
		       supported_countries, allowed_publishers, blocked_publishers,
		       max_qps, timeout_ms, config_version
		FROM bidders
		ORDER BY bidder_id`)
	if err != nil {
		return nil, fmt.Errorf("query bidders: %w", err)
	}
	defer rows.Close()
	var result []*bidder.Bidder
	for rows.Next() {
		var id, name, endpoint string
		var enabled bool
		var formats, countries, allowed, blocked []string
		var maxQPS, timeoutMS int
		var version int64
		if err := rows.Scan(&id, &name, &endpoint, &enabled, &formats, &countries, &allowed, &blocked, &maxQPS, &timeoutMS, &version); err != nil {
			return nil, fmt.Errorf("scan bidder: %w", err)
		}
		if version < 0 {
			return nil, fmt.Errorf("bidder %s has negative config version", id)
		}
		maxInFlight := max(1, min(maxQPS, 100))
		client, err := p.clients.Get(id, endpoint, maxQPS, maxInFlight)
		if err != nil {
			return nil, err
		}
		result = append(result, &bidder.Bidder{ID: id, Name: name, EndpointURL: endpoint, Enabled: enabled,
			SupportedFormats: bidder.FormatSet(formats), SupportedCountries: bidder.UpperSet(countries),
			AllowedPublishers: bidder.Set(allowed), BlockedPublishers: bidder.Set(blocked), MaxQPS: maxQPS,
			MaxInFlight: maxInFlight, Timeout: time.Duration(timeoutMS) * time.Millisecond,
			ConfigVersion: uint64(version), Client: client})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate bidders: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit bidder snapshot transaction: %w", err)
	}
	return result, nil
}

type ClientFactory struct {
	mu         sync.Mutex
	transports map[string]*http.Transport
	clients    map[string]*bidder.HTTPClient
}

func NewClientFactory() *ClientFactory {
	return &ClientFactory{transports: make(map[string]*http.Transport), clients: make(map[string]*bidder.HTTPClient)}
}

func (f *ClientFactory) Get(id, endpoint string, maxQPS, maxInFlight int) (*bidder.HTTPClient, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("bidder %s has invalid endpoint", id)
	}
	key := fmt.Sprintf("%s|%s|%d|%d", id, endpoint, maxQPS, maxInFlight)
	f.mu.Lock()
	defer f.mu.Unlock()
	if client := f.clients[key]; client != nil {
		return client, nil
	}
	transport := f.transports[u.Scheme+"://"+u.Host]
	if transport == nil {
		transport = &http.Transport{
			Proxy: http.ProxyFromEnvironment, MaxIdleConns: 2_000, MaxIdleConnsPerHost: 200,
			MaxConnsPerHost: 500, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 2 * time.Second,
			ResponseHeaderTimeout: 100 * time.Millisecond, ExpectContinueTimeout: 100 * time.Millisecond,
			ForceAttemptHTTP2: true,
		}
		f.transports[u.Scheme+"://"+u.Host] = transport
	}
	client := bidder.NewHTTPClient(id, endpoint, maxQPS, maxInFlight, transport)
	f.clients[key] = client
	return client, nil
}

func (f *ClientFactory) CloseIdleConnections() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, transport := range f.transports {
		transport.CloseIdleConnections()
	}
}
