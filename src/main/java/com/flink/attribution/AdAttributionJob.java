package com.flink.attribution;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flink.attribution.config.PipelineConfig;
import com.flink.attribution.model.*;
import com.flink.attribution.operators.ConvertToEnrichedAdEventFunction;
import com.flink.attribution.operators.DecryptAdTokenFunction;
import com.flink.attribution.operators.DeduplicationFunction;
import com.flink.attribution.sinks.ClickHouseRawEventsSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main Flink job for ad attribution pipeline.
 *
 * Pipeline flow:
 * 1. Read impressions and clicks from Kafka
 * 2. Decrypt ad_token to extract campaign metadata
 * 3. Deduplicate events (30-hour window)
 * 4. Write all events (valid, discarded, duplicates) to ClickHouse raw_events table
 *
 * Required environment variables:
 * - ENCRYPTION_KEY: AES-256 encryption key
 * - KAFKA_BOOTSTRAP_SERVERS: Kafka broker addresses
 * - CLICKHOUSE_URL: ClickHouse JDBC URL
 * - CLICKHOUSE_USER: ClickHouse username
 * - CLICKHOUSE_PASSWORD: ClickHouse password (optional)
 *
 * Run:
 * <pre>
 * export ENCRYPTION_KEY="your-secret-key"
 * export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
 * export CLICKHOUSE_URL="jdbc:clickhouse://localhost:8123/default"
 * export CLICKHOUSE_USER="default"
 * export CLICKHOUSE_PASSWORD=""
 *
 * flink run target/flink-ad-attribution-1.0-SNAPSHOT.jar
 * </pre>
 */
public class AdAttributionJob {

    private static final Logger LOG = LoggerFactory.getLogger(AdAttributionJob.class);
    private static final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    public static void main(String[] args) throws Exception {
        LOG.info("========================================");
        LOG.info("Starting Ad Attribution Pipeline...");
        LOG.info("========================================");

        // Load configuration
        LOG.info("STEP 1: Loading configuration...");
        PipelineConfig config = PipelineConfig.getInstance();
        LOG.info("STEP 1: Configuration loaded successfully");

        // Set up Flink execution environment
        LOG.info("STEP 2: Setting up Flink execution environment...");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        LOG.info("STEP 2: Flink environment created");

        // Enable checkpointing for fault tolerance (every 60 seconds)
        LOG.info("STEP 3: Enabling checkpointing (60s interval)...");
        env.enableCheckpointing(60000);
        LOG.info("STEP 3: Checkpointing enabled");

        // Set parallelism (can be overridden via command line)
        LOG.info("STEP 4: Setting parallelism to 2...");
        env.setParallelism(2);
        LOG.info("STEP 4: Parallelism set to 2");

        // ========================================
        // Step 5: Read from Kafka
        // ========================================
        LOG.info("STEP 5: Configuring Kafka sources...");

        // Kafka source for impressions
        LOG.info("STEP 5a: Building Kafka source for impressions topic...");
        KafkaSource<String> impressionsSource = KafkaSource.<String>builder()
            .setBootstrapServers(config.getKafkaBootstrapServers())
            .setTopics(PipelineConfig.TOPIC_IMPRESSIONS)
            .setGroupId(config.getKafkaGroupId())
            .setStartingOffsets(OffsetsInitializer.earliest())  // Read from beginning
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();
        LOG.info("STEP 5a: Impressions Kafka source built (starting from EARLIEST offset)");

        LOG.info("STEP 5b: Adding impressions source to environment...");
        DataStream<String> impressionsJson = env
            .fromSource(impressionsSource, WatermarkStrategy.noWatermarks(), "Kafka Impressions Source")
            .uid("kafka-impressions-source");
        LOG.info("STEP 5b: Impressions source added to environment");

        // Kafka source for clicks
        LOG.info("STEP 5c: Building Kafka source for clicks topic...");
        KafkaSource<String> clicksSource = KafkaSource.<String>builder()
            .setBootstrapServers(config.getKafkaBootstrapServers())
            .setTopics(PipelineConfig.TOPIC_CLICKS)
            .setGroupId(config.getKafkaGroupId())
            .setStartingOffsets(OffsetsInitializer.earliest())  // Read from beginning
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();
        LOG.info("STEP 5c: Clicks Kafka source built (starting from EARLIEST offset)");

        LOG.info("STEP 5d: Adding clicks source to environment...");
        DataStream<String> clicksJson = env
            .fromSource(clicksSource, WatermarkStrategy.noWatermarks(), "Kafka Clicks Source")
            .uid("kafka-clicks-source");
        LOG.info("STEP 5d: Clicks source added to environment");
        LOG.info("STEP 5: Kafka sources configured successfully");

        // ========================================
        // Step 6: Parse JSON to POJOs
        // ========================================
        LOG.info("STEP 6: Configuring JSON parsing operators...");

        LOG.info("STEP 6a: Adding impressions JSON parser...");
        DataStream<ImpressionEvent> impressions = impressionsJson
            .map(json -> objectMapper.readValue(json, ImpressionEvent.class))
            .name("Parse Impressions JSON")
            .uid("parse-impressions");
        LOG.info("STEP 6a: Impressions JSON parser added");

        LOG.info("STEP 6b: Adding clicks JSON parser...");
        DataStream<ClickEvent> clicks = clicksJson
            .map(json -> objectMapper.readValue(json, ClickEvent.class))
            .name("Parse Clicks JSON")
            .uid("parse-clicks");
        LOG.info("STEP 6b: Clicks JSON parser added");
        LOG.info("STEP 6: JSON parsing operators configured");

        // ========================================
        // Step 7: Convert to EnrichedAdEvent
        // ========================================
        LOG.info("STEP 7: Configuring event enrichment operators...");

        LOG.info("STEP 7a: Adding impressions enrichment operator...");
        DataStream<EnrichedAdEvent> enrichedImpressions = impressions
            .map(new ConvertToEnrichedAdEventFunction.FromImpression())
            .name("Convert Impressions to Enriched")
            .uid("convert-impressions");
        LOG.info("STEP 7a: Impressions enrichment operator added");

        LOG.info("STEP 7b: Adding clicks enrichment operator...");
        DataStream<EnrichedAdEvent> enrichedClicks = clicks
            .map(new ConvertToEnrichedAdEventFunction.FromClick())
            .name("Convert Clicks to Enriched")
            .uid("convert-clicks");
        LOG.info("STEP 7b: Clicks enrichment operator added");
        LOG.info("STEP 7: Event enrichment operators configured");

        // ========================================
        // Step 8: Union streams
        // ========================================
        LOG.info("STEP 8: Unioning impressions and clicks streams...");
        DataStream<EnrichedAdEvent> allAdEvents = enrichedImpressions
            .union(enrichedClicks);
        LOG.info("STEP 8: Streams unioned successfully");

        // ========================================
        // Step 9: Decrypt ad_token
        // ========================================
        LOG.info("STEP 9: Configuring decryption operator...");
        SingleOutputStreamOperator<EnrichedAdEvent> decryptedStream = allAdEvents
            .process(new DecryptAdTokenFunction())
            .name("Decrypt Ad Token")
            .uid("decrypt-ad-token");
        LOG.info("STEP 9: Decryption operator configured");

        // Get valid events (main output)
        LOG.info("STEP 10: Getting valid events stream...");
        DataStream<EnrichedAdEvent> validEvents = decryptedStream;

        // Get discarded events (side output - decryption failures)
        LOG.info("STEP 11: Getting discarded events side output...");
        DataStream<EnrichedAdEvent> discardedEvents = decryptedStream
            .getSideOutput(DecryptAdTokenFunction.DISCARDED_EVENTS_TAG);
        LOG.info("STEP 11: Discarded events side output configured");

        // ========================================
        // Step 12: Deduplicate valid events
        // ========================================
        LOG.info("STEP 12: Configuring deduplication operator...");

        // Key by deduplication key
        LOG.info("STEP 12a: Filtering and keying valid events...");
        KeyedStream<EnrichedAdEvent, DeduplicationKey> keyedStream = validEvents
            .filter(event -> !event.isDiscarded())
            .keyBy(DeduplicationKey::fromEvent);
        LOG.info("STEP 12a: Valid events filtered and keyed");

        LOG.info("STEP 12b: Adding deduplication process function...");
        SingleOutputStreamOperator<EnrichedAdEvent> deduplicatedStream = keyedStream
            .process(new DeduplicationFunction())
            .name("Deduplication")
            .uid("deduplication");
        LOG.info("STEP 12b: Deduplication process function added");

        // Get unique events (main output)
        LOG.info("STEP 13: Getting unique events stream...");
        DataStream<EnrichedAdEvent> uniqueEvents = deduplicatedStream;

        // Get duplicate events (side output)
        LOG.info("STEP 14: Getting duplicate events side output...");
        DataStream<EnrichedAdEvent> duplicateEvents = deduplicatedStream
            .getSideOutput(DeduplicationFunction.DUPLICATE_EVENTS_TAG);
        LOG.info("STEP 14: Duplicate events side output configured");

        // ========================================
        // Step 15: Union all events for raw_events sink
        // ========================================
        LOG.info("STEP 15: Unioning all event streams (unique, discarded, duplicates)...");
        DataStream<EnrichedAdEvent> allEvents = uniqueEvents
            .union(discardedEvents)
            .union(duplicateEvents);
        LOG.info("STEP 15: All event streams unioned");

        // ========================================
        // Step 16: Sink to ClickHouse
        // ========================================
        LOG.info("STEP 16: Configuring ClickHouse sink...");
        allEvents.addSink(ClickHouseRawEventsSink.create())
            .name("ClickHouse Raw Events Sink")
            .uid("clickhouse-raw-events-sink");
        LOG.info("STEP 16: ClickHouse sink configured");

        // ========================================
        // Execute pipeline
        // ========================================
        LOG.info("========================================");
        LOG.info("STEP 17: All operators configured. Starting pipeline execution...");
        LOG.info("========================================");

        env.execute("Ad Attribution Pipeline");

        LOG.info("========================================");
        LOG.info("Pipeline execution completed");
        LOG.info("========================================");
    }
}
