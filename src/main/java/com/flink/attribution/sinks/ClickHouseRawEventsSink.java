package com.flink.attribution.sinks;

import com.flink.attribution.config.PipelineConfig;
import com.flink.attribution.model.EnrichedAdEvent;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Timestamp;

/**
 * ClickHouse sink for raw_events table.
 *
 * Writes ALL events to ClickHouse including:
 * - Valid decrypted events
 * - Discarded events (decryption failures)
 * - Duplicate events
 *
 * Uses JDBC batching for performance:
 * - Batches up to 1000 events (configurable)
 * - Flushes every 5 seconds (configurable)
 * - Provides at-least-once semantics
 *
 * Usage:
 * <pre>
 * DataStream<EnrichedAdEvent> allEvents = ...;
 * allEvents.addSink(ClickHouseRawEventsSink.create())
 *     .name("ClickHouse Raw Events Sink")
 *     .uid("clickhouse-raw-events-sink");
 * </pre>
 */
public class ClickHouseRawEventsSink {

    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseRawEventsSink.class);

    /**
     * SQL INSERT statement for raw_events table.
     */
    private static final String INSERT_SQL =
        "INSERT INTO raw_events (" +
        "  event_id, event_type, timestamp, user_id, session_id, " +
        "  campaign_id, pricing_model, micro_cost, placement, advertiser_id, " +
        "  customer_segment, geo_hash, product_id, " +
        "  is_discarded, is_duplicate, discard_reason" +
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    /**
     * Create ClickHouse sink with configuration from PipelineConfig.
     */
    public static SinkFunction<EnrichedAdEvent> create() {
        PipelineConfig config = PipelineConfig.getInstance();

        JdbcExecutionOptions execOptions = JdbcExecutionOptions.builder()
            .withBatchSize(config.getClickhouseBatchSize())
            .withBatchIntervalMs(config.getClickhouseFlushIntervalMs())
            .withMaxRetries(3)
            .build();

        // Build JDBC URL with compression disabled to avoid LZ4 compatibility issues
        String jdbcUrl = config.getClickhouseUrl();
        if (!jdbcUrl.contains("?")) {
            jdbcUrl += "?compress=false";
        } else if (!jdbcUrl.contains("compress=")) {
            jdbcUrl += "&compress=false";
        }

        JdbcConnectionOptions connOptions = new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
            .withUrl(jdbcUrl)
            .withDriverName("com.clickhouse.jdbc.ClickHouseDriver")
            .withUsername(config.getClickhouseUser())
            .withPassword(config.getClickhousePassword())
            .build();

        LOG.info("Creating ClickHouse sink: url={}, batchSize={}, flushIntervalMs={}",
                config.getClickhouseUrl(),
                config.getClickhouseBatchSize(),
                config.getClickhouseFlushIntervalMs());

        return JdbcSink.sink(
            INSERT_SQL,
            new RawEventStatementBuilder(),
            execOptions,
            connOptions
        );
    }

    /**
     * Statement builder for mapping EnrichedAdEvent to SQL parameters.
     */
    private static class RawEventStatementBuilder implements JdbcStatementBuilder<EnrichedAdEvent> {

        private static final Logger BUILDER_LOG = LoggerFactory.getLogger(RawEventStatementBuilder.class);
        private long eventCount = 0;

        @Override
        public void accept(java.sql.PreparedStatement stmt, EnrichedAdEvent event) throws java.sql.SQLException {
            eventCount++;
            if (eventCount % 10 == 0) {
                BUILDER_LOG.debug("Processing event #{} for ClickHouse insert: event_id={}, type={}, discarded={}, duplicate={}",
                        eventCount, event.getEventId(), event.getEventType(), event.isDiscarded(), event.isDuplicate());
            }
            // Event identification
            stmt.setString(1, event.getEventId());
            stmt.setString(2, event.getEventType() != null ? event.getEventType().getValue() : null);
            stmt.setTimestamp(3, event.getTimestamp() != null ? new Timestamp(event.getTimestamp()) : null);

            // User/Session
            stmt.setString(4, event.getUserId());
            stmt.setString(5, event.getSessionId());

            // Decrypted ad_token fields (may be null if discarded)
            stmt.setString(6, event.getCampaignId());
            stmt.setString(7, event.getPricingModel());

            if (event.getMicroCost() != null) {
                stmt.setBigDecimal(8, event.getMicroCost());
            } else {
                stmt.setNull(8, java.sql.Types.DECIMAL);
            }

            stmt.setString(9, event.getPlacement());
            stmt.setString(10, event.getAdvertiserId());
            stmt.setString(11, event.getCustomerSegment());
            stmt.setString(12, event.getGeoHash());

            // Product
            stmt.setString(13, event.getProductId());

            // Quality flags (boolean)
            stmt.setBoolean(14, event.isDiscarded());
            stmt.setBoolean(15, event.isDuplicate());
            stmt.setString(16, event.getDiscardReason());
        }
    }
}
