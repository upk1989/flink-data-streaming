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

    private static class UserSession {
        String sessionId;
        String userId;
        String productId;
        String campaignId;
        AdTokenData tokenData;

        UserSession(String sessionId, String userId, String productId,
                    String campaignId, AdTokenData tokenData) {
            this.sessionId = sessionId;
            this.userId = userId;
            this.productId = productId;
            this.campaignId = campaignId;
            this.tokenData = tokenData;
                    }
    }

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
     * Generate session-based events with realistic user journeys.
     * Each session has multiple impressions followed by potential clicks
     * 
     * @param  numSessions Number of user sessions to generate
     * @param intervalMs Interval between events in milliseconds
     */
    public void generateSessionBasedEvents(int numSessions, long intervalMs)
    throws Exception {
        LOG.info("Generating {} sessions with realistic user journeys", numSessions);

        int totalImpressions = 0;
        int totalClicks = 0;

        for (int i=0; i<numSessions; i++) {
            // create one user session with consistent data
            UserSession session = createSession();

            //generate impressions for this session
            int numImpressions = 2 + random.nextInt(4);
            for (int j=0; j< numImpressions; j++) {
                ImpressionEvent impression = createImpressionForSession(session);
                String json = objectMapper.writeValueAsString(impression);

                ProducerRecord<String, String> record = new ProducerRecord<>(PipelineConfig.TOPIC_IMPRESSIONS, impression.getUserId(), json);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        LOG.error("Failed to send impressions {}", impression.getEventId(), exception);
                    } else {
                        LOG.debug(" Sent Impressions: {} for session: {}", impression.getEventId(), impression.getSessionId());
                    }
                });

                totalImpressions++;
                if (intervalMs>0) {
                    Thread.sleep(intervalMs);
                }
            }
            
            // 70% chance user clicks after viewing impressions
            if (random.nextDouble() < 0.70) {
                int numClicks = 1 + random.nextInt(2);  // 1-2 clicks
                for (int j = 0; j < numClicks; j++) {
                    ClickEvent click = createClickForSession(session);
                    String json = objectMapper.writeValueAsString(click);

                    ProducerRecord<String, String> record = new ProducerRecord<>(
                        PipelineConfig.TOPIC_CLICKS,
                        click.getUserId(),
                        json
                    );

                    producer.send(record, (metadata, exception) -> {
                        if (exception != null) {
                            LOG.error("Failed to send click: {}", click.getEventId(), exception);
                        } else {
                            LOG.debug("Sent click: {} for session: {}",
                                    click.getEventId(), click.getSessionId());
                        }
                    });

                    totalClicks++;
                    if (intervalMs > 0) {
                        Thread.sleep(intervalMs);
                    }
                }
            }
        }
        producer.flush();
        LOG.info("Generated {} sessions: {} impressions, {} clicks (CTR:     {:.1f}%)",
                numSessions, totalImpressions, totalClicks,
                (totalClicks * 100.0 / totalImpressions));
    }

    /**
     * Create an impression event for a specific session.
     * Uses consistent session/user/product/campaign data.
     */
    private ImpressionEvent createImpressionForSession(UserSession session) 
    throws Exception {
        ImpressionEvent impression = new ImpressionEvent();
        impression.setEventId(UUID.randomUUID().toString());
        impression.setTimestamp(System.currentTimeMillis());
        impression.setUserId(session.userId);
        impression.setSessionId(session.sessionId);
        impression.setProductId(session.productId);

        // Encrypt the session's tokenData (same token for all events in session)
        String encryptedToken =
    EncryptionUtil.encryptAdToken(session.tokenData);
        impression.setAdToken(encryptedToken);

        return impression;
    }

    /**
     * Create a click event for a specific session.
     * Uses consistent session/user/product/campaign data.
     */
    private ClickEvent createClickForSession(UserSession session) throws 
    Exception {
        ClickEvent click = new ClickEvent();
        click.setEventId(UUID.randomUUID().toString());
        click.setTimestamp(System.currentTimeMillis());
        click.setUserId(session.userId);
        click.setSessionId(session.sessionId);
        click.setProductId(session.productId);

        // Encrypt the session's tokenData (same token for all events in session)
        String encryptedToken =
    EncryptionUtil.encryptAdToken(session.tokenData);
        click.setAdToken(encryptedToken);

        return click;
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
        //impression.setEventId("imp_" + eventNum);
        impression.setEventId( UUID.randomUUID().toString());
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
        //click.setEventId("clk_" + eventNum);
        click.setEventId(UUID.randomUUID().toString());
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
     * Create a user session with consistent session/user/product/campaign 
     data.
    */
    private UserSession createSession() throws Exception {
        // Generate unique session ID (shorted UUID)
        String sessionId = UUID.randomUUID().toString();
        String userId = randomElement(USERS);
        String productId = randomElement(PRODUCTS);
        String campaignId = randomElement(CAMPAIGNS);

        // Create ad token data that will be reused for all events in this session
        AdTokenData tokenData = new AdTokenData();
        tokenData.setCampaignId(campaignId);
        tokenData.setPricingModel(randomElement(PRICING_MODELS).getValue());
        tokenData.setMicroCost(randomBidPrice());
        tokenData.setPlacement(randomElement(PLACEMENTS).getValue());
        tokenData.setAdvertiserId(randomElement(ADVERTISERS));

        tokenData.setCustomerSegment(randomElement(CUSTOMER_SEGMENTS).getValue());
        tokenData.setGeoHash(randomElement(GEO_HASHES));
        
        return new UserSession(sessionId, userId, productId, campaignId, tokenData);
        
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
            // Test the new session-based generator
            generator.generateSessionBasedEvents(20, 100);  // 20 sessions, 100ms  between events

            LOG.info("Data generation complete!");

        } finally {
            generator.close();
        }
        }
}
