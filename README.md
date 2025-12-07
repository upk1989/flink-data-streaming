# Flink Ad Attribution Pipeline

Real-time ad attribution and aggregation pipeline for food delivery applications using Apache Flink.

## Project Overview

This project implements a **production-grade ad attribution system** that:
- Processes millions of ad impressions, clicks, and orders in real-time
- Performs order attribution based on pricing models (CPM, CPC, CPO)
- Handles encrypted ad tokens to protect bidding and targeting data
- Deduplicates events and filters invalid data
- Enriches orders with product catalog data (combo mapping)
- Aggregates metrics for ad serving and reporting
- Stores raw events and aggregated metrics in ClickHouse

**Use Case:** Food delivery platform (similar to DoorDash, Uber Eats) with ad-supported restaurant discovery.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Data Sources (Producers)                  │
│  - Ad Server (generates encrypted impressions/clicks)       │
│  - Order Service (generates order events)                   │
│  - Catalog Service (product metadata)                       │
│  - Campaign Service (campaign configuration)                │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│                     Kafka Message Bus                        │
│                                                              │
│  Topics:                                                     │
│  - campaign_metadata  (plaintext)                           │
│  - impressions        (encrypted ad_token)                  │
│  - clicks             (encrypted ad_token)                  │
│  - orders             (plaintext)                           │
│  - product_catalog    (plaintext)                           │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│                  Apache Flink Pipeline                       │
│                                                              │
│  1. Decryption Layer                                        │
│     - Decrypt ad_token (AES-256-GCM)                        │
│     - Extract campaign metadata                             │
│     - Mark decryption failures as discarded                 │
│                                                              │
│  2. Validation & Deduplication Layer                        │
│     - Validate customer segments, geo_hash                  │
│     - Deduplicate (session_id, user_id, placement, model)   │
│     - 30-hour deduplication window                          │
│                                                              │
│  3. Enrichment Layer                                        │
│     - Join with product catalog (broadcast state)           │
│     - Map order items to combo products                     │
│                                                              │
│  4. Attribution Engine                                      │
│     - Track user journey (impressions + clicks)             │
│     - Match orders to campaigns                             │
│     - CPM/CPC: Last view/click, 3-day window                │
│     - CPO: Last click, in-session only                      │
│     - Tag in-session vs indirect attribution                │
│                                                              │
│  5. Aggregation Layer                                       │
│     - Hourly tumbling windows                               │
│     - Metrics: impressions, clicks, orders, revenue,        │
│       ad_spend, ROAS, CTR, conversion_rate                  │
│     - Dimensions: campaign, pricing_model, advertiser,      │
│       product, segment, geo_hash, placement                 │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│                      ClickHouse                              │
│                                                              │
│  Tables:                                                     │
│  - raw_events               (all events including discarded)│
│  - attributed_orders        (successful attributions)       │
│  - hourly_campaign_metrics  (aggregated metrics)            │
└─────────────────────────────────────────────────────────────┘
```

---

## Data Flow

### 1. Ad Impression/Click Flow

```
Ad Server → Encrypt ad_token → Kafka (impressions/clicks topic)
                                      ↓
                              Flink: Decrypt ad_token
                                      ↓
                              Extract: campaign_id, pricing_model, micro_cost,
                                       placement, advertiser_id, customer_segment,
                                       geo_hash
                                      ↓
                              Validate & Deduplicate
                                      ↓
                              Store in state (for attribution)
```

### 2. Order Attribution Flow

```
Order Service → Kafka (orders topic)
                      ↓
              Flink: Receive order
                      ↓
              Enrich with product catalog (map items to combos)
                      ↓
              Lookup user's impressions/clicks in state
                      ↓
              Apply attribution rules:
              - CPM: Last impression within 3 days
              - CPC: Last click within 3 days
              - CPO: Last click in same session
                      ↓
              Tag as in-session or indirect
                      ↓
              Output attributed order
```

### 3. Aggregation Flow

```
Attributed Orders → Hourly Window (tumbling)
                          ↓
                  Group by: campaign, pricing_model, advertiser,
                           product, segment, geo_hash, placement
                          ↓
                  Compute: SUM(orders), SUM(revenue), SUM(ad_spend),
                          COUNT(impressions), COUNT(clicks)
                          ↓
                  Calculate: ROAS, CTR, conversion_rate
                          ↓
                  Sink to ClickHouse
```

---

## Kafka Topics

| Topic | Schema | Encryption | Purpose |
|-------|--------|------------|---------|
| `campaign_metadata` | CampaignMetadata | ❌ No | Campaign configuration, bidding settings, targeting |
| `impressions` | ImpressionEvent | ✅ ad_token | User viewed an ad |
| `clicks` | ClickEvent | ✅ ad_token | User clicked an ad |
| `orders` | OrderEvent | ❌ No | User completed a purchase |
| `product_catalog` | ProductCatalog | ❌ No | Product information, combo mappings |

---

## Ad Token Encryption

**Purpose:** Protect sensitive bidding and targeting data from tampering and scraping.

**Encrypted Payload (ad_token):**
```json
{
  "campaign_id": "camp_123",
  "pricing_model": "CPC",
  "micro_cost": 0.35,
  "placement": "homepage_banner",
  "advertiser_id": "rest_001",
  "customer_segment": "premium_customer",
  "geo_hash": "9q8yy"
}
```

**Algorithm:** AES-256-GCM
- **Key:** Derived from `ENCRYPTION_KEY` environment variable via SHA-256
- **IV:** 12-byte random initialization vector (unique per encryption)
- **Tag:** 128-bit authentication tag (prevents tampering)

**Format:** Base64-encoded `[IV (12 bytes) + Ciphertext + Auth Tag]`

---

## Key Components

### Data Models (✅ Complete)

**Enums:**
- `CustomerSegment` - new_customer, premium_customer
- `PricingModel` - CPM, CPC, CPO
- `EventType` - impression, click, product_view, add_to_cart, order
- `Placement` - homepage_banner, restaurant_page_top, checkout_sidebar, search_results_sponsored, category_promoted
- `ProductType` - single, combo

**Core Classes:**
- `AdTokenData` - 7-field encrypted payload
- `CampaignMetadata` - Campaign configuration with auto/static bidding
- `EncryptionUtil` - AES-256-GCM encryption/decryption utility

**Event Models:**
- `ImpressionEvent` - Ad impression with encrypted ad_token
- `ClickEvent` - Ad click with encrypted ad_token
- `OrderEvent` - Purchase with order items
- `OrderItem` - Individual product in an order
- `ProductCatalog` - Product info with combo component mapping
- `EnrichedAdEvent` - Decrypted & enriched impression/click

---

### Flink Operators (⏳ Pending)

**1. Decryption Operator**
- Input: ImpressionEvent / ClickEvent
- Process: Decrypt ad_token → Extract AdTokenData
- Output: EnrichedAdEvent
- Error Handling: Mark decryption failures as discarded

**2. Validation Operator**
- Input: EnrichedAdEvent
- Process: Validate customer_segment enum, geo_hash format
- Output: EnrichedAdEvent
- Error Handling: Mark validation failures as discarded

**3. Deduplication Operator**
- Input: EnrichedAdEvent
- State: Keyed by (session_id, user_id, placement, pricing_model)
- TTL: 30 hours (24h + 6h buffer)
- Output: Unique events only
- Side Output: Duplicates to raw_events

**4. Product Enrichment Operator**
- Input: OrderEvent + ProductCatalog (broadcast state)
- Process: Map order items to combo products
- Output: Enriched OrderEvent

**5. Attribution Operator**
- Input: EnrichedAdEvent + OrderEvent
- State: User journey (impressions/clicks per user)
- Logic: Match orders to campaigns based on pricing model
- Output: AttributedOrder

**6. Aggregation Operator**
- Input: AttributedOrder + EnrichedAdEvent
- Windows: Hourly tumbling windows
- Process: Compute metrics per dimension
- Output: HourlyCampaignMetrics

---

### Sinks (⏳ Pending)

**1. ClickHouse Raw Events Sink**
- Table: `raw_events`
- Data: All events (valid, discarded, duplicates)

**2. ClickHouse Attributed Orders Sink**
- Table: `attributed_orders`
- Data: Successfully attributed orders

**3. ClickHouse Metrics Sink**
- Table: `hourly_campaign_metrics`
- Data: Aggregated hourly metrics

---

### Producers (⏳ Pending)

**1. Campaign Metadata Producer**
- Generates campaign configurations
- Auto-bid vs static bid campaigns
- Targeting attributes

**2. Impression/Click Producer (MockDataGenerator)** ✅ **Implemented**
- Simulates ad server with realistic user behavior
- Session-based generation: 2-5 impressions → clicks (70% CTR)
- Encrypts ad_token (AES-256-GCM)
- UUID-based unique event IDs
- Legacy mode: Random independent events

**3. Order Producer**
- Simulates order service
- Generates orders with items
- Some orders attributed, some organic

**4. Product Catalog Producer**
- Sends product metadata
- Includes combo product definitions

---

## Attribution Rules

### CPM (Cost Per Mille) - Last View Attribution
- **Window:** 3 days
- **Rule:** Attribute order to the **last impression** within 3 days
- **Attribution Type:**
  - In-session: Order session_id matches impression session_id
  - Indirect: Order within 3 days but different session

### CPC (Cost Per Click) - Last Click Attribution
- **Window:** 3 days
- **Rule:** Attribute order to the **last click** within 3 days
- **Attribution Type:**
  - In-session: Order session_id matches click session_id
  - Indirect: Order within 3 days but different session

### CPO (Cost Per Order) - Last Click, In-Session Only
- **Window:** Same session only
- **Rule:** Attribute order to the **last click** in the **same session**
- **Attribution Type:**
  - In-session only (indirect not applicable)

---

## Bidding System

### Auto-Bid Campaigns
- `is_auto_bid = true`
- `bid` field is null/ignored
- `micro_cost` is dynamic (from real-time auction)
- Each impression/click may have different micro_cost

### Static-Bid Campaigns
- `is_auto_bid = false`
- `bid` field contains fixed price (e.g., $0.35)
- `micro_cost` = campaign.bid (same for all impressions/clicks)

---

## ClickHouse Schema

### Table 1: raw_events
```sql
CREATE TABLE raw_events (
    event_id String,
    event_type Enum('impression', 'click', 'view', 'add_to_cart', 'order'),
    timestamp DateTime,
    user_id String,
    session_id String,

    -- Decrypted ad_token fields (null for orders)
    campaign_id Nullable(String),
    pricing_model Nullable(Enum('CPM', 'CPC', 'CPO')),
    micro_cost Nullable(Decimal(10,4)),
    placement Nullable(String),
    advertiser_id Nullable(String),
    customer_segment Nullable(Enum('new_customer', 'premium_customer')),
    geo_hash Nullable(String),

    product_id Nullable(String),
    order_value Nullable(Decimal(10,2)),

    -- Quality flags
    is_discarded Boolean DEFAULT false,
    is_duplicate Boolean DEFAULT false,
    discard_reason Nullable(String),

    ingestion_timestamp DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (timestamp, event_type);
```

### Table 2: attributed_orders
```sql
CREATE TABLE attributed_orders (
    order_id String,
    order_timestamp DateTime,
    user_id String,
    campaign_id String,
    pricing_model Enum('CPM', 'CPC', 'CPO'),
    attribution_type Enum('in_session', 'indirect'),
    attributed_event_id String,
    attributed_event_timestamp DateTime,
    product_id String,
    advertiser_id String,
    customer_segment Enum('new_customer', 'premium_customer'),
    geo_hash String,
    placement String,
    order_value Decimal(10,2),
    micro_cost Decimal(10,4)
) ENGINE = MergeTree()
ORDER BY (order_timestamp, campaign_id);
```

### Table 3: hourly_campaign_metrics
```sql
CREATE TABLE hourly_campaign_metrics (
    hour DateTime,
    campaign_id String,
    pricing_model Enum('CPM', 'CPC', 'CPO'),
    advertiser_id String,
    product_id String,
    customer_segment Enum('new_customer', 'premium_customer'),
    geo_hash String,
    placement String,

    -- Metrics
    impressions UInt64,
    clicks UInt64,
    orders UInt64,
    revenue Decimal(12,2),
    ad_spend Decimal(12,2),
    in_session_orders UInt64,
    indirect_orders UInt64

) ENGINE = SummingMergeTree()
ORDER BY (hour, campaign_id, pricing_model, advertiser_id, product_id,
          customer_segment, geo_hash, placement);
```

**Computed Metrics (via Materialized Views or queries):**
- `ROAS = revenue / ad_spend`
- `CTR = clicks / impressions`
- `conversion_rate = orders / clicks`

---

## Implementation Status

### ✅ Completed (Phase 1: Data Models)

- [x] Enums (CustomerSegment, PricingModel, EventType, Placement, ProductType)
- [x] AdTokenData POJO (7-field encrypted payload)
- [x] CampaignMetadata POJO (bidding config, targeting)
- [x] EncryptionUtil (AES-256-GCM encryption/decryption)
- [x] Event POJOs (ImpressionEvent, ClickEvent, OrderEvent, OrderItem, ProductCatalog)
- [x] EnrichedAdEvent (decrypted & enriched event)
- [x] Maven project structure (pom.xml)

### ⏳ In Progress (Phase 2: Flink Operators)

- [ ] Configuration class for environment variables
- [ ] Decryption operator
- [ ] Validation operator
- [ ] Deduplication operator with state (30-hour TTL)
- [ ] Product catalog enrichment with broadcast state
- [ ] Attribution engine with keyed state
- [ ] Hourly aggregation operator

### 📋 Pending (Phase 3: Infrastructure)

- [ ] ClickHouse table creation scripts
- [ ] ClickHouse sinks (JDBC)
- [ ] Main Flink job orchestrator

### 📋 Pending (Phase 4: Data Producers)

- [ ] Campaign metadata producer
- [x] Impression/Click producer (with encrypted ad_token) - **Session-based generation implemented**
- [ ] Order producer
- [ ] Product catalog producer

---

## Environment Setup

### Prerequisites
- Java 11+
- Apache Flink 1.18.0
- Apache Kafka 3.5+
- ClickHouse 23.x+
- Maven 3.6+

### Environment Variables

Create a `.env` file in the project root:

```bash
# Encryption key (minimum 16 characters, recommend 32+)
ENCRYPTION_KEY="your-secret-256-bit-key-here-make-it-long-and-random"

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS="localhost:9092"

# ClickHouse configuration
CLICKHOUSE_URL="jdbc:clickhouse://localhost:8123/default"
CLICKHOUSE_USER="default"
CLICKHOUSE_PASSWORD=""
```

---

## Build & Run

### Build the project
```bash
mvn clean package
```

This creates a fat JAR: `target/flink-ad-attribution-1.0-SNAPSHOT.jar`

### Run locally (once implemented)
```bash
# Set environment variables
export ENCRYPTION_KEY="your-secret-key"
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"

# Run Flink job
flink run target/flink-ad-attribution-1.0-SNAPSHOT.jar
```

---

## Testing

### Test Encryption/Decryption
```java
AdTokenData tokenData = new AdTokenData(
    "camp_123", "CPC", new BigDecimal("0.35"),
    "homepage_banner", "rest_001", "premium_customer", "9q8yy"
);

String encrypted = EncryptionUtil.encryptAdToken(tokenData);
AdTokenData decrypted = EncryptionUtil.decryptAdToken(encrypted);

assert decrypted.getCampaignId().equals("camp_123");
```

---

## Next Steps

1. **Create Configuration Class** - Centralize environment variable management
2. **Implement Decryption Operator** - First Flink operator to decrypt ad_token
3. **Implement Validation Operator** - Validate decrypted data
4. **Implement Deduplication Operator** - Use Flink keyed state with TTL
5. **Build Attribution Engine** - Core business logic for order attribution
6. **Create Aggregation Operator** - Hourly windowed aggregations
7. **Set up ClickHouse** - Create tables and test sinks
8. **Build Producers** - Generate test data
9. **End-to-End Testing** - Verify complete pipeline

---

## Learning Goals

This project teaches:
- **Apache Flink Fundamentals:** DataStreams, operators, transformations
- **Stateful Stream Processing:** Keyed state, state TTL, broadcast state
- **Event Time Processing:** Watermarks, windows, late data handling
- **Kafka Integration:** Sources, sinks, serialization
- **Data Quality:** Deduplication, validation, discarded events
- **Real-World Use Case:** Ad attribution, bidding systems, aggregations
- **Production Patterns:** Encryption, error handling, monitoring

---

## Architecture Decisions

### Why Encrypt ad_token?
- **Security:** Protect bidding prices from competitors
- **Privacy:** Hide user targeting segments (GDPR/CCPA compliance)
- **Tamper-proof:** Users can't modify auction results
- **Flexibility:** Ad server controls what data to include

### Why Deduplication with 30-hour Window?
- **24 hours:** Standard attribution window
- **+6 hours:** Buffer for late-arriving events (network delays, retries)
- **State TTL:** Automatically cleans up old state

### Why Broadcast State for Product Catalog?
- **Small dataset:** Product catalog is relatively small (~thousands of products)
- **Read-heavy:** Every order needs product lookup
- **Efficient:** Broadcast once to all operators vs per-event lookup

### Why ClickHouse?
- **OLAP optimized:** Fast analytical queries on aggregated data
- **Column-oriented:** Efficient storage for metrics
- **Real-time:** Low-latency inserts and queries
- **Aggregations:** SummingMergeTree for automatic rollups

---

## Contributing

This is a learning project. Feel free to:
- Add more event types (product_view, add_to_cart)
- Implement multi-touch attribution models
- Add real-time dashboards (Grafana + ClickHouse)
- Optimize state management and checkpointing
- Add comprehensive testing

---

## License

MIT License - Free to use for learning and commercial purposes.

---

## Project Structure

```
flink-data-streaming/
├── pom.xml                          # Maven build configuration
├── README.md                        # This file
├── .env                            # Environment variables (not committed)
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/flink/attribution/
│   │   │       ├── model/           # ✅ Data models & POJOs
│   │   │       │   ├── CustomerSegment.java
│   │   │       │   ├── PricingModel.java
│   │   │       │   ├── EventType.java
│   │   │       │   ├── Placement.java
│   │   │       │   ├── ProductType.java
│   │   │       │   ├── AdTokenData.java
│   │   │       │   ├── CampaignMetadata.java
│   │   │       │   ├── ImpressionEvent.java
│   │   │       │   ├── ClickEvent.java
│   │   │       │   ├── OrderEvent.java
│   │   │       │   ├── OrderItem.java
│   │   │       │   ├── ProductCatalog.java
│   │   │       │   └── EnrichedAdEvent.java
│   │   │       ├── utils/           # ✅ Utilities
│   │   │       │   ├── EncryptionUtil.java
│   │   │       │   └── DecryptionException.java
│   │   │       ├── config/          # ⏳ Configuration
│   │   │       ├── operators/       # ⏳ Flink operators
│   │   │       ├── sinks/           # ⏳ ClickHouse sinks
│   │   │       ├── producers/       # ⏳ Kafka producers
│   │   │       └── AdAttributionJob.java  # ⏳ Main job
│   │   └── resources/
│   │       └── log4j2.properties
│   └── test/
│       └── java/
└── scripts/
    └── clickhouse/                  # ⏳ Table schemas
```

---

**Status:** Phase 1 Complete (Data Models) | Phase 2 In Progress (Flink Operators) | Phase 4 Partial (Session-Based Data Generator)

**Last Updated:** 2025-12-07
