# Quickstart Guide: End-to-End Pipeline

This guide will help you run the minimal end-to-end ad attribution pipeline.

## What This Pipeline Does

```
Mock Data Generator → Kafka → Flink (Decrypt + Deduplicate) → ClickHouse
```

**Features:**
- ✅ Decrypt encrypted ad_token from impressions/clicks
- ✅ Deduplicate events (30-hour window)
- ✅ Write all events to ClickHouse raw_events table
- ✅ Track metrics (decryption success/failure, duplicates)

---

## Prerequisites

### 1. Java 11+
```bash
java -version
# Should show Java 11 or higher
```

### 2. Apache Kafka (Running)
```bash
# Option A: Local Kafka
# Download from https://kafka.apache.org/downloads
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka
bin/kafka-server-start.sh config/server.properties

# Create topics
bin/kafka-topics.sh --create --topic impressions --bootstrap-server localhost:9092 --partitions 2 --replication-factor 1
bin/kafka-topics.sh --create --topic clicks --bootstrap-server localhost:9092 --partitions 2 --replication-factor 1

# Option B: Docker
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
```

### 3. ClickHouse (Running)
```bash
# Option A: Local ClickHouse
# Download from https://clickhouse.com/docs/en/install

# Option B: Docker (Recommended for testing)
docker run -d --name clickhouse \
  -p 8123:8123 \
  -p 9000:9000 \
  clickhouse/clickhouse-server:latest

# Verify ClickHouse is running
curl http://localhost:8123
# Should return "Ok."
```

### 4. Apache Flink (Optional - for cluster deployment)
```bash
# Download from https://flink.apache.org/downloads.html
# For local testing, we'll run Flink embedded (no separate installation needed)
```

---

## Setup Steps

### Step 1: Set Environment Variables

Create a `.env` file (already exists) and set:

```bash
export ENCRYPTION_KEY="my-super-secret-encryption-key-32-chars-minimum"
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export CLICKHOUSE_URL="jdbc:clickhouse://localhost:8123/default"
export CLICKHOUSE_USER="default"
export CLICKHOUSE_PASSWORD=""
```

Load environment variables:
```bash
source .env
```

**Verify:**
```bash
echo $ENCRYPTION_KEY
echo $KAFKA_BOOTSTRAP_SERVERS
echo $CLICKHOUSE_URL
```

---

### Step 2: Create ClickHouse Tables

```bash
# Connect to ClickHouse
clickhouse-client --host localhost --port 9000

# Or via Docker
docker exec -it clickhouse clickhouse-client
```

Run the schema creation script:
```sql
-- Copy and paste contents from scripts/clickhouse/create_tables.sql
-- Or run directly:
```

```bash
clickhouse-client --host localhost --port 9000 --multiquery < scripts/clickhouse/create_tables.sql
```

**Verify table created:**
```sql
SHOW TABLES;
DESCRIBE raw_events;
```

---

### Step 3: Build the Project

```bash
mvn clean package
```

This creates: `target/flink-ad-attribution-1.0-SNAPSHOT.jar`

---

### Step 4: Run the Pipeline

#### Option A: Run Locally (Embedded Flink)

```bash
# Make sure environment variables are set
source .env

# Run the Flink job locally
java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar \
  com.flink.attribution.AdAttributionJob
```

#### Option B: Run on Flink Cluster

```bash
# Start Flink cluster
$FLINK_HOME/bin/start-cluster.sh

# Submit job
$FLINK_HOME/bin/flink run \
  --class com.flink.attribution.AdAttributionJob \
  target/flink-ad-attribution-1.0-SNAPSHOT.jar

# Check Flink Web UI
open http://localhost:8081
```

---

### Step 5: Generate Test Data

In a new terminal, run the mock data generator:

```bash
# Set environment variables
source .env

# Run data generator
java -cp target/flink-ad-attribution-1.0-SNAPSHOT.jar \
  com.flink.attribution.producers.MockDataGenerator
```

**Default Mode (Session-Based):** Generates realistic user journeys
- 20 user sessions
- 2-5 impressions per session (same user/product/campaign)
- 70% of sessions have 1-2 clicks
- UUID-based unique event IDs
- Tests realistic attribution scenarios

**To use legacy random mode:** Edit `MockDataGenerator.main()` to call `generateImpressions()` and `generateClicks()` instead

---

### Step 6: Verify Data in ClickHouse

```sql
-- Connect to ClickHouse
clickhouse-client --host localhost --port 9000

-- Count total events
SELECT count() FROM raw_events;

-- Count by event type
SELECT event_type, count()
FROM raw_events
GROUP BY event_type;

-- Count discarded events by reason
SELECT discard_reason, count()
FROM raw_events
WHERE is_discarded = 1
GROUP BY discard_reason;

-- Count duplicates
SELECT count()
FROM raw_events
WHERE is_duplicate = 1;

-- View recent events
SELECT
    event_id,
    event_type,
    timestamp,
    campaign_id,
    pricing_model,
    is_discarded,
    is_duplicate,
    discard_reason
FROM raw_events
ORDER BY timestamp DESC
LIMIT 20;

-- Event quality metrics
SELECT
    count() as total_events,
    sum(is_discarded) as discarded_events,
    sum(is_duplicate) as duplicate_events,
    count() - sum(is_discarded) - sum(is_duplicate) as valid_events,
    (count() - sum(is_discarded) - sum(is_duplicate)) / count() * 100 as valid_percentage
FROM raw_events;
```

---

## Expected Results

After running the data generator, you should see:

### Kafka Topics
```bash
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic impressions --from-beginning
# Should show impression events with encrypted ad_token
```

### Flink Logs
```
2025-11-30 15:30:12 INFO  DecryptAdTokenFunction - DecryptAdTokenFunction initialized
2025-11-30 15:30:13 INFO  DeduplicationFunction - DeduplicationFunction initialized with TTL: 30 hours
2025-11-30 15:30:15 INFO  ClickHouseRawEventsSink - Creating ClickHouse sink: url=jdbc:clickhouse://localhost:8123/default
...
2025-11-30 15:31:00 INFO  Decryption success: 95, failures: 5
2025-11-30 15:31:00 INFO  Duplicates detected: 10
```

### ClickHouse (Session-Based Mode)
```
Total Events: ~67-103 events (varies by random click-through)
├─ Valid: Most events (session-based has no malformed events by default)
├─ Impressions: 40-100 (2-5 per session × 20 sessions)
└─ Clicks: 27-47 (70% sessions × 1-2 clicks)

Event Characteristics:
- Same session_id for related impressions + clicks
- Same user_id, product_id, campaign_id within session
- Realistic click-through rate (~64%)
- UUID event IDs (e.g., "550e8400-e29b-41d4-a716-446655440000")
```

**Expected Log Output:**
```
Generated 20 sessions: 67 impressions, 43 clicks (CTR: 64.2%)
```

---

## Monitoring

### Flink Web UI (if running on cluster)
- URL: http://localhost:8081
- View job status, metrics, task managers
- Check metrics: `decryption_success`, `decryption_failure`, `duplicates_total`

### ClickHouse Monitoring
```sql
-- Continuous monitoring (run in loop)
SELECT
    count() as events,
    sum(is_discarded) as discarded,
    sum(is_duplicate) as duplicates,
    now() as query_time
FROM raw_events;
```

---

## Troubleshooting

### Issue: "ENCRYPTION_KEY environment variable not set"
```bash
# Make sure to export the variable
export ENCRYPTION_KEY="your-secret-key-here"

# Verify
echo $ENCRYPTION_KEY
```

### Issue: "Failed to connect to Kafka"
```bash
# Check Kafka is running
bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# Check topics exist
bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Issue: "Failed to connect to ClickHouse"
```bash
# Test ClickHouse connection
curl http://localhost:8123
clickhouse-client --host localhost --port 9000 --query "SELECT 1"
```

### Issue: "No events in ClickHouse"
```bash
# Check Flink job is running
# Check Kafka consumers are consuming
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group flink-ad-attribution --describe

# Check Flink logs for errors
tail -f logs/flink-*.log
```

---

## Next Steps

Once the pipeline is running successfully:

1. **Add More Operators:**
   - Validation operator (validate customer_segment, geo_hash)
   - Product catalog enrichment (combo product mapping)
   - Attribution engine (match orders to campaigns)
   - Hourly aggregation (compute metrics)

2. **Add More Data:**
   - Order events
   - Product catalog
   - Campaign metadata

3. **Add More Sinks:**
   - attributed_orders table
   - hourly_campaign_metrics table

4. **Production Hardening:**
   - Configure state backend (RocksDB)
   - Set up checkpointing to persistent storage (HDFS, S3)
   - Add monitoring and alerting
   - Configure autoscaling

---

## Clean Up

```bash
# Stop Flink job
$FLINK_HOME/bin/flink cancel <job-id>

# Or Ctrl+C if running locally

# Stop Flink cluster
$FLINK_HOME/bin/stop-cluster.sh

# Drop ClickHouse table
clickhouse-client --query "DROP TABLE IF EXISTS raw_events"

# Delete Kafka topics
bin/kafka-topics.sh --delete --topic impressions --bootstrap-server localhost:9092
bin/kafka-topics.sh --delete --topic clicks --bootstrap-server localhost:9092

# Stop Docker containers (if used)
docker stop clickhouse kafka
docker rm clickhouse kafka
```

---

## Summary

You now have a **working end-to-end pipeline**:

```
✅ Mock data generation (impressions + clicks with encrypted ad_token)
✅ Kafka message bus (2 topics)
✅ Flink processing (decrypt + deduplicate)
✅ ClickHouse storage (all events)
✅ Metrics tracking (success/failure/duplicates)
```

**Next:** Expand this foundation by adding more operators (attribution, aggregation, enrichment).

Happy streaming! 🚀
