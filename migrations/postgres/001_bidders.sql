CREATE TABLE IF NOT EXISTS bidders (
    bidder_id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    endpoint_url TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    supported_formats TEXT[] NOT NULL,
    supported_countries TEXT[] NOT NULL,
    allowed_publishers TEXT[] NOT NULL DEFAULT '{}',
    blocked_publishers TEXT[] NOT NULL DEFAULT '{}',
    max_qps INTEGER NOT NULL CHECK (max_qps > 0),
    timeout_ms INTEGER NOT NULL CHECK (timeout_ms > 0),
    auth_secret_ref TEXT,
    config_version BIGINT NOT NULL CHECK (config_version >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
