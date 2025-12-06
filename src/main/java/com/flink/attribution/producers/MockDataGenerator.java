package com.flink.attribution.producers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flink.attribution.config.PipelineConfig;
import com.flink.attribution.model.*;
import com.flink.attribution.utils.EncryptionUtil;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Mock data generator for testing the ad attribution pipeline.
 *
 * Generates realistic test data:
 * - Impressions with encrypted ad_token
 * - Clicks with encrypted ad_token
 * - Some intentional duplicates (10%)
 * - Some malformed events for testing error handling (5%)
 *
 * Usage:
 * <pre>
 * MockDataGenerator generator = new MockDataGenerator();
 * generator.generateImpressions(1000, 100);  // 1000 events, 100ms interval
 * generator.generateClicks(100, 500);         // 100 events, 500ms interval
 * generator.close();
 * </pre>
 */
public class MockDataGenerator {

    private static final Logger LOG = LoggerFactory.getLogger(MockDataGenerator.class);
    private static final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());

    private final KafkaProducer<String, String> producer;
    private final Random random = new Random();
    private final AtomicLong eventCounter = new AtomicLong(0);

    // Test data pools
    private static final String[] USERS = {"user_001", "user_002", "user_003", "user_004", "user_005"};
    private static final String[] SESSIONS = {"session_001", "session_002", "session_003"};
    private static final String[] CAMPAIGNS = {"camp_pizza_001", "camp_burger_002", "camp_sushi_003"};
    private static final String[] PRODUCTS = {"prod_pizza_789", "prod_burger_456", "prod_sushi_123"};
    private static final String[] ADVERTISERS = {"rest_001", "rest_002", "rest_003"};
    private static final String[] GEO_HASHES = {"9q8yy", "9q9p1", "9q5c4"};
    private static final Placement[] PLACEMENTS = Placement.values();
    private static final PricingModel[] PRICING_MODELS = PricingModel.values();
    private static final CustomerSegment[] CUSTOMER_SEGMENTS = CustomerSegment.values();

    public MockDataGenerator() {
        PipelineConfig config = PipelineConfig.getInstance();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getKafkaBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);

        this.producer = new KafkaProducer<>(props);

        LOG.info("MockDataGenerator initialized. Kafka: {}", config.getKafkaBootstrapServers());
    }

    /**
     * Generate impression events and send to Kafka.
     *
     * @param count Number of events to generate
     * @param intervalMs Interval between events in milliseconds
     */
    public void generateImpressions(int count, long intervalMs) throws Exception {
        LOG.info("Generating {} impressions with {}ms interval", count, intervalMs);

        for (int i = 0; i < count; i++) {
            ImpressionEvent impression = createImpression(i);
            String json = objectMapper.writeValueAsString(impression);

            ProducerRecord<String, String> record = new ProducerRecord<>(
                PipelineConfig.TOPIC_IMPRESSIONS,
                impression.getUserId(),  // Key by user_id for partitioning
                json
            );

            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    LOG.error("Failed to send impression: {}", impression.getEventId(), exception);
                } else {
                    LOG.debug("Sent impression: {} to partition: {}, offset: {}",
                            impression.getEventId(), metadata.partition(), metadata.offset());
                }
            });

            if (intervalMs > 0) {
                Thread.sleep(intervalMs);
            }
        }

        producer.flush();
        LOG.info("Generated {} impressions", count);
    }

    /**
     * Generate click events and send to Kafka.
     *
     * @param count Number of events to generate
     * @param intervalMs Interval between events in milliseconds
     */
    public void generateClicks(int count, long intervalMs) throws Exception {
        LOG.info("Generating {} clicks with {}ms interval", count, intervalMs);

        for (int i = 0; i < count; i++) {
            ClickEvent click = createClick(i);
            String json = objectMapper.writeValueAsString(click);

            ProducerRecord<String, String> record = new ProducerRecord<>(
                PipelineConfig.TOPIC_CLICKS,
                click.getUserId(),  // Key by user_id for partitioning
                json
            );

            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    LOG.error("Failed to send click: {}", click.getEventId(), exception);
                } else {
                    LOG.debug("Sent click: {} to partition: {}, offset: {}",
                            click.getEventId(), metadata.partition(), metadata.offset());
                }
            });

            if (intervalMs > 0) {
                Thread.sleep(intervalMs);
            }
        }

        producer.flush();
        LOG.info("Generated {} clicks", count);
    }

    /**
     * Create a mock impression event.
     */
    private ImpressionEvent createImpression(int index) throws Exception {
        long eventNum = eventCounter.incrementAndGet();

        // 10% chance of duplicate (reuse same session + user + campaign)
        boolean isDuplicate = random.nextDouble() < 0.10;

        String sessionId = isDuplicate ? SESSIONS[0] : randomElement(SESSIONS);
        String userId = isDuplicate ? USERS[0] : randomElement(USERS);
        String campaignId = isDuplicate ? CAMPAIGNS[0] : randomElement(CAMPAIGNS);

        ImpressionEvent impression = new ImpressionEvent();
        impression.setEventId("imp_" + eventNum);
        impression.setTimestamp(System.currentTimeMillis());
        impression.setUserId(userId);
        impression.setSessionId(sessionId);
        impression.setProductId(randomElement(PRODUCTS));

        // 5% chance of malformed ad_token (for testing error handling)
        if (random.nextDouble() < 0.05) {
            impression.setAdToken("MALFORMED_TOKEN_" + random.nextInt(1000));
            LOG.debug("Created malformed impression: {}", impression.getEventId());
        } else {
            // Create and encrypt ad_token
            AdTokenData tokenData = new AdTokenData();
            tokenData.setCampaignId(campaignId);
            tokenData.setPricingModel(randomElement(PRICING_MODELS).getValue());
            tokenData.setMicroCost(randomBidPrice());
            tokenData.setPlacement(randomElement(PLACEMENTS).getValue());
            tokenData.setAdvertiserId(randomElement(ADVERTISERS));
            tokenData.setCustomerSegment(randomElement(CUSTOMER_SEGMENTS).getValue());
            tokenData.setGeoHash(randomElement(GEO_HASHES));

            String encryptedToken = EncryptionUtil.encryptAdToken(tokenData);
            impression.setAdToken(encryptedToken);
        }

        return impression;
    }

    /**
     * Create a mock click event.
     */
    private ClickEvent createClick(int index) throws Exception {
        long eventNum = eventCounter.incrementAndGet();

        // 10% chance of duplicate
        boolean isDuplicate = random.nextDouble() < 0.10;

        String sessionId = isDuplicate ? SESSIONS[0] : randomElement(SESSIONS);
        String userId = isDuplicate ? USERS[0] : randomElement(USERS);
        String campaignId = isDuplicate ? CAMPAIGNS[0] : randomElement(CAMPAIGNS);

        ClickEvent click = new ClickEvent();
        click.setEventId("clk_" + eventNum);
        click.setTimestamp(System.currentTimeMillis());
        click.setUserId(userId);
        click.setSessionId(sessionId);
        click.setProductId(randomElement(PRODUCTS));

        // 5% chance of malformed ad_token
        if (random.nextDouble() < 0.05) {
            click.setAdToken("MALFORMED_TOKEN_" + random.nextInt(1000));
            LOG.debug("Created malformed click: {}", click.getEventId());
        } else {
            // Create and encrypt ad_token
            AdTokenData tokenData = new AdTokenData();
            tokenData.setCampaignId(campaignId);
            tokenData.setPricingModel(randomElement(PRICING_MODELS).getValue());
            tokenData.setMicroCost(randomBidPrice());
            tokenData.setPlacement(randomElement(PLACEMENTS).getValue());
            tokenData.setAdvertiserId(randomElement(ADVERTISERS));
            tokenData.setCustomerSegment(randomElement(CUSTOMER_SEGMENTS).getValue());
            tokenData.setGeoHash(randomElement(GEO_HASHES));

            String encryptedToken = EncryptionUtil.encryptAdToken(tokenData);
            click.setAdToken(encryptedToken);
        }

        return click;
    }

    /**
     * Generate random bid price between $0.10 and $2.00.
     */
    private BigDecimal randomBidPrice() {
        double price = 0.10 + (random.nextDouble() * 1.90);  // $0.10 - $2.00
        return BigDecimal.valueOf(price).setScale(4, BigDecimal.ROUND_HALF_UP);
    }

    /**
     * Get random element from array.
     */
    private <T> T randomElement(T[] array) {
        return array[random.nextInt(array.length)];
    }

    /**
     * Close the producer.
     */
    public void close() {
        LOG.info("Closing Kafka producer");
        producer.close();
    }

    /**
     * Main method for standalone testing.
     */
    public static void main(String[] args) throws Exception {
        LOG.info("Starting MockDataGenerator...");

        MockDataGenerator generator = new MockDataGenerator();

        try {
            // Generate 100 impressions (one every 100ms)
            generator.generateImpressions(100, 100);

            // Wait a bit
            Thread.sleep(1000);

            // Generate 50 clicks (one every 200ms)
            generator.generateClicks(50, 200);

            LOG.info("Data generation complete!");

        } finally {
            generator.close();
        }
    }
}
