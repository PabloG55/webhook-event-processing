CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Main table for ingesting all raw events
CREATE TABLE events (
    event_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    client_id VARCHAR(100) NOT NULL,
    source_system VARCHAR(100) NOT NULL,
    received_at TIMESTAMPTZ DEFAULT NOW(),
    status VARCHAR(50) NOT NULL, -- 'received', 'processing', 'processed', 'failed_transform'
    raw_payload JSONB NOT NULL,
    transformed_payload JSONB,
    processing_error TEXT,
    payload_hash VARCHAR(64) -- For idempotency checks
);

-- Index for fast lookups by the admin endpoint
CREATE INDEX idx_events_client_id_received_at ON events (client_id, received_at DESC);
-- Index for finding duplicate payloads
CREATE INDEX idx_events_payload_hash ON events (payload_hash);

-- Table to track status of individual delivery attempts
CREATE TABLE deliveries (
    delivery_id SERIAL PRIMARY KEY,
    event_id UUID REFERENCES events(event_id) ON DELETE CASCADE,
    destination_type VARCHAR(50) NOT NULL, -- 'http', 'postgres'
    destination_target VARCHAR(512) NOT NULL,
    status VARCHAR(50) NOT NULL, -- 'pending', 'success', 'failed_retrying', 'failed_permanent'
    attempts INT DEFAULT 0,
    last_attempt_at TIMESTAMPTZ,
    error_message TEXT
);

-- Index for finding all deliveries for a specific event
CREATE INDEX idx_deliveries_event_id ON deliveries (event_id);
-- Index for finding all deliveries with a certain status
CREATE INDEX idx_deliveries_status ON deliveries (status);