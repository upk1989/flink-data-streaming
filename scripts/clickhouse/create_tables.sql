-- ClickHouse Schema for Ad Attribution Pipeline
-- Database: default (or create custom database)

-- ============================================================================
-- Table: raw_events
-- Purpose: Store ALL ad events (impressions, clicks) including discarded and duplicates
-- Retention: Configure based on needs (e.g., 90 days)
-- ============================================================================

CREATE TABLE IF NOT EXISTS raw_events (
    -- Event identification
    event_id String,
    event_type String,  -- 'impression', 'click', 'product_view', 'add_to_cart', 'order'
    timestamp DateTime,

    -- User/Session information
    user_id String,
    session_id String,

    -- Decrypted ad_token fields
    campaign_id Nullable(String),
    pricing_model Nullable(String),  -- 'CPM', 'CPC', 'CPO'
    micro_cost Nullable(Decimal(10, 4)),
    placement Nullable(String),  -- 'homepage_banner', 'restaurant_page_top', etc.
    advertiser_id Nullable(String),
    customer_segment Nullable(String),  -- 'new_customer', 'premium_customer'
    geo_hash Nullable(String),

    -- Product information
    product_id Nullable(String),

    -- Quality flags (boolean: true = 1, false = 0)
    is_discarded Bool DEFAULT false,  -- true = discarded (decryption failed, etc.)
    is_duplicate Bool DEFAULT false,  -- true = duplicate event
    discard_reason Nullable(String),  -- e.g., "ad_token_decryption_failed"

    -- Metadata
    ingestion_timestamp DateTime DEFAULT now()

) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (timestamp, event_type, event_id)
TTL timestamp + INTERVAL 90 DAY  -- Auto-delete after 90 days
SETTINGS index_granularity = 8192;

-- ============================================================================
-- Indexes for common queries
-- ============================================================================

-- Index for campaign-level queries
ALTER TABLE raw_events ADD INDEX idx_campaign_id campaign_id TYPE bloom_filter GRANULARITY 1;

-- Index for user-level queries
ALTER TABLE raw_events ADD INDEX idx_user_id user_id TYPE bloom_filter GRANULARITY 1;

-- Index for session-level queries
ALTER TABLE raw_events ADD INDEX idx_session_id session_id TYPE bloom_filter GRANULARITY 1;

-- ============================================================================
-- Materialized View: Valid events only (for quick queries)
-- ============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS raw_events_valid
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (timestamp, event_type)
AS
SELECT *
FROM raw_events
WHERE is_discarded = 0 AND is_duplicate = 0;

-- ============================================================================
-- Useful Queries for Testing
-- ============================================================================

-- Count events by type
-- SELECT event_type, count() FROM raw_events GROUP BY event_type;

-- Count discarded events by reason
-- SELECT discard_reason, count() FROM raw_events WHERE is_discarded = 1 GROUP BY discard_reason;

-- Count duplicates by campaign
-- SELECT campaign_id, count() FROM raw_events WHERE is_duplicate = 1 GROUP BY campaign_id ORDER BY count() DESC LIMIT 10;

-- Recent events (last hour)
-- SELECT * FROM raw_events WHERE timestamp > now() - INTERVAL 1 HOUR ORDER BY timestamp DESC LIMIT 100;

-- Event quality metrics
-- SELECT
--     count() as total_events,
--     sum(is_discarded) as discarded_events,
--     sum(is_duplicate) as duplicate_events,
--     count() - sum(is_discarded) - sum(is_duplicate) as valid_events
-- FROM raw_events;
