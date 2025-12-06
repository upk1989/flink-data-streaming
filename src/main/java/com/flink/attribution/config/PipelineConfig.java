package com.flink.attribution.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Configuration class for the ad attribution pipeline.
 * Reads configuration from environment variables.
 *
 * Required environment variables:
 * - ENCRYPTION_KEY: AES-256 encryption key (minimum 16 characters)
 * - KAFKA_BOOTSTRAP_SERVERS: Kafka broker addresses
 * - CLICKHOUSE_URL: ClickHouse JDBC URL
 * - CLICKHOUSE_USER: ClickHouse username
 * - CLICKHOUSE_PASSWORD: ClickHouse password
 *
 * Optional environment variables:
 * - KAFKA_GROUP_ID: Consumer group ID (default: "flink-ad-attribution")
 * - CLICKHOUSE_BATCH_SIZE: Batch size for inserts (default: 1000)
 * - CLICKHOUSE_FLUSH_INTERVAL_MS: Flush interval in milliseconds (default: 5000)
 */
public class PipelineConfig {

    private static final Logger LOG = LoggerFactory.getLogger(PipelineConfig.class);

    // Encryption
    private final String encryptionKey;

    // Kafka
    private final String kafkaBootstrapServers;
    private final String kafkaGroupId;

    // ClickHouse
    private final String clickhouseUrl;
    private final String clickhouseUser;
    private final String clickhousePassword;
    private final int clickhouseBatchSize;
    private final long clickhouseFlushIntervalMs;

    // Kafka Topics
    public static final String TOPIC_IMPRESSIONS = "impressions";
    public static final String TOPIC_CLICKS = "clicks";

    // Defaults
    private static final String DEFAULT_KAFKA_GROUP_ID = "flink-ad-attribution";
    private static final int DEFAULT_CLICKHOUSE_BATCH_SIZE = 1000;
    private static final long DEFAULT_CLICKHOUSE_FLUSH_INTERVAL_MS = 5000;

    private PipelineConfig() {
        // Load from environment variables
        this.encryptionKey = getRequiredEnv("ENCRYPTION_KEY");
        this.kafkaBootstrapServers = getRequiredEnv("KAFKA_BOOTSTRAP_SERVERS");
        this.clickhouseUrl = getRequiredEnv("CLICKHOUSE_URL");
        this.clickhouseUser = getRequiredEnv("CLICKHOUSE_USER");
        this.clickhousePassword = getEnv("CLICKHOUSE_PASSWORD", "");

        // Optional configs with defaults
        this.kafkaGroupId = getEnv("KAFKA_GROUP_ID", DEFAULT_KAFKA_GROUP_ID);
        this.clickhouseBatchSize = getEnvAsInt("CLICKHOUSE_BATCH_SIZE", DEFAULT_CLICKHOUSE_BATCH_SIZE);
        this.clickhouseFlushIntervalMs = getEnvAsLong("CLICKHOUSE_FLUSH_INTERVAL_MS", DEFAULT_CLICKHOUSE_FLUSH_INTERVAL_MS);

        validateConfig();
        logConfig();
    }

    /**
     * Get singleton instance of configuration.
     */
    public static PipelineConfig getInstance() {
        return Holder.INSTANCE;
    }

    // Singleton holder
    private static class Holder {
        private static final PipelineConfig INSTANCE = new PipelineConfig();
    }

    /**
     * Validate configuration values.
     */
    private void validateConfig() {
        if (encryptionKey.length() < 16) {
            throw new IllegalStateException("ENCRYPTION_KEY must be at least 16 characters long");
        }

        if (!clickhouseUrl.startsWith("jdbc:clickhouse://")) {
            throw new IllegalStateException("CLICKHOUSE_URL must start with 'jdbc:clickhouse://'");
        }

        if (clickhouseBatchSize <= 0) {
            throw new IllegalStateException("CLICKHOUSE_BATCH_SIZE must be positive");
        }

        if (clickhouseFlushIntervalMs <= 0) {
            throw new IllegalStateException("CLICKHOUSE_FLUSH_INTERVAL_MS must be positive");
        }
    }

    /**
     * Log configuration (without sensitive values).
     */
    private void logConfig() {
        LOG.info("Pipeline Configuration:");
        LOG.info("  Kafka Bootstrap Servers: {}", kafkaBootstrapServers);
        LOG.info("  Kafka Group ID: {}", kafkaGroupId);
        LOG.info("  Kafka Topics: impressions={}, clicks={}", TOPIC_IMPRESSIONS, TOPIC_CLICKS);
        LOG.info("  ClickHouse URL: {}", clickhouseUrl);
        LOG.info("  ClickHouse User: {}", clickhouseUser);
        LOG.info("  ClickHouse Batch Size: {}", clickhouseBatchSize);
        LOG.info("  ClickHouse Flush Interval: {}ms", clickhouseFlushIntervalMs);
        LOG.info("  Encryption Key: {}... (length={})", encryptionKey.substring(0, Math.min(4, encryptionKey.length())), encryptionKey.length());
    }

    // Getters
    public String getEncryptionKey() {
        return encryptionKey;
    }

    public String getKafkaBootstrapServers() {
        return kafkaBootstrapServers;
    }

    public String getKafkaGroupId() {
        return kafkaGroupId;
    }

    public String getClickhouseUrl() {
        return clickhouseUrl;
    }

    public String getClickhouseUser() {
        return clickhouseUser;
    }

    public String getClickhousePassword() {
        return clickhousePassword;
    }

    public int getClickhouseBatchSize() {
        return clickhouseBatchSize;
    }

    public long getClickhouseFlushIntervalMs() {
        return clickhouseFlushIntervalMs;
    }

    // Helper methods
    private static String getRequiredEnv(String key) {
        String value = System.getenv(key);
        if (value == null || value.isEmpty()) {
            throw new IllegalStateException("Required environment variable not set: " + key);
        }
        return value;
    }

    private static String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value != null && !value.isEmpty()) ? value : defaultValue;
    }

    private static int getEnvAsInt(String key, int defaultValue) {
        String value = System.getenv(key);
        if (value == null || value.isEmpty()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            LOG.warn("Invalid integer value for {}: {}. Using default: {}", key, value, defaultValue);
            return defaultValue;
        }
    }

    private static long getEnvAsLong(String key, long defaultValue) {
        String value = System.getenv(key);
        if (value == null || value.isEmpty()) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            LOG.warn("Invalid long value for {}: {}. Using default: {}", key, value, defaultValue);
            return defaultValue;
        }
    }
}
