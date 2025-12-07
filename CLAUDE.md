# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Real-time ad attribution pipeline built with Apache Flink for food delivery applications. Processes encrypted ad impressions/clicks, performs order attribution based on pricing models (CPM/CPC/CPO), and aggregates metrics for ad serving.

**Tech Stack:** Java 11, Apache Flink 1.18.0, Kafka 3.5+, ClickHouse 23.x+, Maven 3.6+

## Build and Run Commands

### Build
```bash
mvn clean package
```
Creates fat JAR: `target/flink-ad-attribution-1.0-SNAPSHOT.jar`

### Infrastructure Setup
```bash
# One-time setup: starts Kafka + ClickHouse via Docker, creates topics
./setup.sh

# Load environment variables
source .env

# Create ClickHouse tables
docker exec -i clickhouse clickhouse-client --multiquery < scripts/clickhouse/create_tables.sql
```

### Run Pipeline
```bash
# Run locally (embedded Flink)
./run.sh

# Or directly with java
java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar com.flink.attribution.AdAttributionJob
```

### Generate Test Data
```bash
# In separate terminal, generates impressions/clicks with encrypted ad_token
./generate-data.sh

# Or directly with java
java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar com.flink.attribution.producers.MockDataGenerator
```

**Data Generation Modes:**
- **Session-based (Recommended):** Generates realistic user journeys with 2-5 impressions per session, followed by clicks (70% probability). Each session maintains consistent user_id, session_id, product_id, and campaign_id.
- **Legacy mode:** Generates random independent impressions and clicks (preserved for backward compatibility)

### Reset Kafka Topics
```bash
# Clear old data and recreate topics (useful after encryption key changes)
./reset-topics.sh
```

### Verify Data in ClickHouse
```bash
docker exec -it clickhouse clickhouse-client

# Sample queries
SELECT event_type, count() FROM raw_events GROUP BY event_type;
SELECT discard_reason, count() FROM raw_events WHERE is_discarded = 1 GROUP BY discard_reason;
SELECT count() FROM raw_events WHERE is_duplicate = 1;
```

## Architecture

### Pipeline Flow
```
Kafka (impressions/clicks with encrypted ad_token)
  → Flink: Decrypt ad_token (AES-256-GCM)
  → Flink: Deduplicate (30-hour window with keyed state)
  → ClickHouse: raw_events table (all events including discarded/duplicates)
```

**Future operators (not yet implemented):**
- Attribution Engine: Match orders to campaigns (CPM/CPC/CPO rules)
- Aggregation: Hourly metrics (ROAS, CTR, conversion rate)
- Enrichment: Product catalog mapping (combo products)

### Key Architectural Patterns

**Ad Token Encryption:**
- `ImpressionEvent` and `ClickEvent` contain encrypted `ad_token` field (Base64-encoded)
- Encrypted payload includes: `campaign_id`, `pricing_model`, `micro_cost`, `placement`, `advertiser_id`, `customer_segment`, `geo_hash`
- Decrypted via `EncryptionUtil.decryptAdToken()` which uses AES-256-GCM with key from `ENCRYPTION_KEY` env var
- Decryption failures are marked as discarded and sent to side output

**Stateful Processing:**
- Deduplication uses Flink `ValueState` with 30-hour TTL
- Keyed by `DeduplicationKey`: `(session_id, user_id, campaign_id, placement, pricing_model)`
- State automatically cleaned up by Flink's TTL mechanism
- First occurrence stored in state, subsequent occurrences marked as duplicates

**Side Outputs Pattern:**
- Main output: Successfully processed events
- Side output `DISCARDED_EVENTS_TAG`: Decryption failures (preserves encrypted token for debugging)
- Side output `DUPLICATE_EVENTS_TAG`: Duplicate events detected by deduplication
- All three streams are unioned and sent to ClickHouse `raw_events` table

**Configuration:**
- `PipelineConfig` singleton loads from environment variables
- Required: `ENCRYPTION_KEY`, `KAFKA_BOOTSTRAP_SERVERS`, `CLICKHOUSE_URL`, `CLICKHOUSE_USER`
- Optional: `KAFKA_GROUP_ID`, `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_BATCH_SIZE`, `CLICKHOUSE_FLUSH_INTERVAL_MS`

### Code Organization

```
src/main/java/com/flink/attribution/
├── model/                    # POJOs and enums
│   ├── *Event.java          # ImpressionEvent, ClickEvent, OrderEvent, EnrichedAdEvent
│   ├── AdTokenData.java     # Decrypted ad token payload
│   ├── DeduplicationKey.java # Composite key for deduplication
│   └── *Segment|Model|Type.java # Enums
├── operators/               # Flink operators
│   ├── DecryptAdTokenFunction.java        # ProcessFunction for decryption
│   ├── DeduplicationFunction.java         # KeyedProcessFunction for dedup
│   └── ConvertToEnrichedAdEventFunction.java  # Maps events to EnrichedAdEvent
├── sinks/                   # ClickHouse sinks
│   └── ClickHouseRawEventsSink.java
├── producers/               # Kafka data generators
│   └── MockDataGenerator.java  # Supports session-based + legacy generation modes
├── utils/                   # Utilities
│   ├── EncryptionUtil.java  # AES-256-GCM encryption/decryption
│   ├── EncryptionTest.java  # Test utility for encryption/decryption
│   └── DecryptionException.java
├── config/                  # Configuration
│   └── PipelineConfig.java  # Env var management
└── AdAttributionJob.java    # Main Flink job orchestration
```

### Operator Implementation Pattern

When creating new Flink operators:

1. **Extend appropriate base class:**
   - `ProcessFunction<IN, OUT>` for stateless transformations
   - `KeyedProcessFunction<KEY, IN, OUT>` for stateful operations with keyed state
   - Use generics to define input/output types

2. **Use side outputs for error handling:**
   ```java
   public static final OutputTag<EventType> SIDE_OUTPUT_TAG =
       new OutputTag<EventType>("tag-name"){};

   // In processElement:
   ctx.output(SIDE_OUTPUT_TAG, event);  // Side output
   out.collect(event);                   // Main output
   ```

3. **Add metrics in `open()` method:**
   ```java
   @Override
   public void open(Configuration parameters) throws Exception {
       super.open(parameters);
       counter = getRuntimeContext().getMetricGroup().counter("metric_name");
   }
   ```

4. **Configure state with TTL for stateful operators:**
   ```java
   StateTtlConfig ttlConfig = StateTtlConfig
       .newBuilder(Time.hours(30))
       .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
       .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
       .build();

   ValueStateDescriptor<StateType> descriptor =
       new ValueStateDescriptor<>("state-name", StateType.class);
   descriptor.enableTimeToLive(ttlConfig);
   state = getRuntimeContext().getState(descriptor);
   ```

5. **Assign UIDs for operator compatibility:**
   ```java
   stream
       .process(new MyOperator())
       .name("Human Readable Name")
       .uid("unique-operator-id");  // Critical for savepoint compatibility
   ```

### Attribution Rules (Future Implementation)

- **CPM:** Last impression within 3 days (in-session or indirect)
- **CPC:** Last click within 3 days (in-session or indirect)
- **CPO:** Last click in same session only

In-session = order `session_id` matches impression/click `session_id`

### Environment Variables

All configuration loaded from environment variables via `PipelineConfig.getInstance()`:

```bash
# Required
ENCRYPTION_KEY="32+ character key for AES-256"
KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
CLICKHOUSE_URL="jdbc:clickhouse://localhost:8123/default"
CLICKHOUSE_USER="default"

# Optional (with defaults)
CLICKHOUSE_PASSWORD=""
KAFKA_GROUP_ID="flink-ad-attribution"
CLICKHOUSE_BATCH_SIZE="1000"
CLICKHOUSE_FLUSH_INTERVAL_MS="5000"
```

## Development Patterns

### Adding New Event Types

1. Create POJO in `model/` package with Jackson annotations
2. Ensure proper getters/setters for Flink serialization
3. If adding encrypted fields, update `EncryptionUtil` and `AdTokenData`
4. Create Kafka source in `AdAttributionJob.java`
5. Add conversion logic to `EnrichedAdEvent` if needed

### Generating Session-Based Test Data

Use `generateSessionBasedEvents()` for realistic user journeys:

```java
MockDataGenerator generator = new MockDataGenerator();

// Generate 20 sessions with realistic user behavior
generator.generateSessionBasedEvents(20, 100);
// - Each session: 2-5 impressions
// - 70% of sessions: 1-2 clicks
// - 100ms interval between events
// - Same user_id, session_id, product_id, campaign_id within session

generator.close();
```

**Key Benefits:**
- Realistic attribution testing (sessions have consistent data)
- Tests deduplication logic with natural duplicates
- Simulates actual user click-through behavior
- UUID-based event_id ensures uniqueness

**Legacy Mode (Random Events):**
```java
// Still available for specific test scenarios
generator.generateImpressions(100, 100);
generator.generateClicks(50, 200);
```

### Testing Encryption/Decryption

Use the `EncryptionTest` utility to verify encryption/decryption:

```bash
# Test round-trip encryption/decryption
source .env
java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar com.flink.attribution.utils.EncryptionTest

# Test decryption of a specific token from Kafka
java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar com.flink.attribution.utils.EncryptionTest "encrypted_token_here"
```

Or programmatically:
```java
AdTokenData data = new AdTokenData("camp_123", "CPC",
    new BigDecimal("0.35"), "homepage_banner", "rest_001",
    "premium_customer", "9q8yy");
String encrypted = EncryptionUtil.encryptAdToken(data);
AdTokenData decrypted = EncryptionUtil.decryptAdToken(encrypted);
```

### ClickHouse Schema Patterns

- Use `MergeTree` engine for raw events
- Partition by `toYYYYMMDD(timestamp)` for time-based queries
- Use `Nullable` types for fields from decrypted ad_token (may be null if decryption fails)
- Add bloom filter indexes for high-cardinality fields (user_id, session_id, campaign_id)
- Use `Bool` type (not `UInt8`) for boolean flags (is_discarded, is_duplicate)

### Implementation Status

**Completed:**
- Data models and POJOs (enums, event classes, encryption utilities)
- Decryption operator with side outputs
- Deduplication operator with stateful processing (30-hour TTL)
- ClickHouse raw_events sink (with compression disabled for compatibility)
- Mock data generator with session-based user journeys
- Configuration management
- End-to-end pipeline: Kafka → Decrypt → Deduplicate → ClickHouse ✓
- Encryption test utility for debugging
- Kafka topic reset script

**Recent Updates (2025-12-07):**
- Added session-based event generation to MockDataGenerator (realistic user journeys)
- Implemented UserSession class for consistent session/user/product/campaign data
- UUID-based event_id generation (replaced sequential counters)
- generateSessionBasedEvents() method: 2-5 impressions per session, 70% click-through rate
- Fixed ClickHouse JDBC driver compatibility (upgraded to 0.7.1, disabled LZ4 compression)
- Fixed AdTokenData serialization issue (@JsonIgnore annotations on helper methods)
- Reduced encrypted token size from 444 to 292 characters
- Fixed Kafka topic reset script (correct path to kafka-topics.sh)

**Pending:**
- Validation operator (customer_segment enum, geo_hash format)
- Product catalog enrichment with broadcast state
- Attribution engine with user journey tracking
- Hourly aggregation operator (tumbling windows)
- Additional ClickHouse tables (attributed_orders, hourly_campaign_metrics)

## Troubleshooting

**"ENCRYPTION_KEY not set"**
- Source `.env` file: `source .env`
- Verify it's loaded: `echo $ENCRYPTION_KEY`

**Decryption failures ("Failed to decrypt ad_token")**
- Old data in Kafka may be encrypted with a different key
- Solution: `./reset-topics.sh` then regenerate data with `./generate-data.sh`
- Test encryption: `source .env && java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar com.flink.attribution.utils.EncryptionTest`

**ClickHouse JDBC errors ("Magic is not correct - expect [-126] but got [-60]")**
- LZ4 compression compatibility issue between driver and server
- Fixed by adding `compress=false` to JDBC URL in `ClickHouseRawEventsSink.java`
- ClickHouse JDBC driver must be 0.7.1+ for ClickHouse server 25.x+

**Jackson serialization errors ("Unrecognized field 'pricingModelEnum'")**
- Fixed by adding `@JsonIgnore` to helper methods in `AdTokenData.java`
- Clear Kafka topics and regenerate data after this fix

**State too large**
- Adjust TTL in `DeduplicationFunction.DEDUPLICATION_TTL`

**ClickHouse connection refused**
- Verify container running: `docker ps | grep clickhouse`
- Check URL in `.env`: `CLICKHOUSE_URL="jdbc:clickhouse://localhost:8123/default"`

**Kafka topic not found**
- Create topics: `docker exec kafka-kraft /opt/kafka/bin/kafka-topics.sh --create --topic <topic> --bootstrap-server localhost:9092`
- Or use: `./reset-topics.sh`
