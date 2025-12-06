package com.flink.attribution.operators;

import com.flink.attribution.model.AdTokenData;
import com.flink.attribution.model.EnrichedAdEvent;
import com.flink.attribution.utils.DecryptionException;
import com.flink.attribution.utils.EncryptionUtil;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Unified decryption operator for ad events (impressions and clicks).
 *
 * Decrypts the ad_token field to extract campaign metadata:
 * - campaign_id
 * - pricing_model
 * - micro_cost
 * - placement
 * - advertiser_id
 * - customer_segment
 * - geo_hash
 *
 * Main Output: Successfully decrypted events
 * Side Output: Failed decryption events (marked as discarded)
 *
 * Usage:
 * <pre>
 * DataStream<EnrichedAdEvent> impressions = ...;
 *
 * SingleOutputStreamOperator<EnrichedAdEvent> decrypted = impressions
 *     .process(new DecryptAdTokenFunction())
 *     .name("Decrypt Ad Token")
 *     .uid("decrypt-ad-token");
 *
 * // Get valid events
 * DataStream<EnrichedAdEvent> validEvents = decrypted;
 *
 * // Get discarded events
 * DataStream<EnrichedAdEvent> discardedEvents = decrypted
 *     .getSideOutput(DecryptAdTokenFunction.DISCARDED_EVENTS_TAG);
 * </pre>
 */
public class DecryptAdTokenFunction extends ProcessFunction<EnrichedAdEvent, EnrichedAdEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(DecryptAdTokenFunction.class);

    /**
     * Side output tag for events that failed decryption.
     * These events are marked as discarded and include the encrypted ad_token for debugging.
     */
    public static final OutputTag<EnrichedAdEvent> DISCARDED_EVENTS_TAG =
        new OutputTag<EnrichedAdEvent>("discarded-events"){};

    // Metrics
    private transient Counter successCounter;
    private transient Counter failureCounter;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        // Initialize metrics
        successCounter = getRuntimeContext()
            .getMetricGroup()
            .counter("decryption_success");

        failureCounter = getRuntimeContext()
            .getMetricGroup()
            .counter("decryption_failure");

        // Verify encryption is configured
        if (!EncryptionUtil.isEncryptionConfigured()) {
            LOG.error("ENCRYPTION_KEY environment variable is not properly configured!");
            throw new IllegalStateException(
                "ENCRYPTION_KEY environment variable is not set or too short. " +
                "Please set a key with at least 16 characters.");
        }

        LOG.info("DecryptAdTokenFunction initialized successfully");
    }

    @Override
    public void processElement(EnrichedAdEvent event,
                              Context ctx,
                              Collector<EnrichedAdEvent> out) throws Exception {

        String eventId = event.getEventId();
        String encryptedToken = event.getAdToken();

        // Skip if already processed (shouldn't happen, but safety check)
        if (event.isDiscarded()) {
            LOG.warn("Event {} is already marked as discarded, skipping", eventId);
            ctx.output(DISCARDED_EVENTS_TAG, event);
            return;
        }

        // Validate ad_token exists
        if (encryptedToken == null || encryptedToken.isEmpty()) {
            LOG.warn("Event {} has null or empty ad_token", eventId);
            markAsDiscarded(event, "ad_token_missing", ctx);
            failureCounter.inc();
            return;
        }

        try {
            // Decrypt ad_token
            AdTokenData tokenData = EncryptionUtil.decryptAdToken(encryptedToken);

            // Validate decrypted data is not null
            if (tokenData == null) {
                LOG.warn("Decryption returned null for event {}", eventId);
                markAsDiscarded(event, "ad_token_decryption_returned_null", ctx);
                failureCounter.inc();
                return;
            }

            // Apply decrypted data to enriched event
            event.applyAdTokenData(tokenData);

            // Log success (at trace level to avoid spam)
            if (LOG.isTraceEnabled()) {
                LOG.trace("Successfully decrypted ad_token for event {}: campaign_id={}, pricing_model={}",
                         eventId, tokenData.getCampaignId(), tokenData.getPricingModel());
            }

            // Emit to main output
            out.collect(event);
            successCounter.inc();

        } catch (DecryptionException e) {
            // Decryption failed - log with encrypted token for debugging
            LOG.error("Failed to decrypt ad_token for event {}: encrypted_token={}, error={}",
                     eventId,
                     truncateToken(encryptedToken),
                     e.getMessage());

            markAsDiscarded(event, "ad_token_decryption_failed", ctx);
            failureCounter.inc();

        } catch (Exception e) {
            // Unexpected error during decryption
            LOG.error("Unexpected error while decrypting ad_token for event {}: {}",
                     eventId, e.getMessage(), e);

            markAsDiscarded(event, "ad_token_decryption_error", ctx);
            failureCounter.inc();
        }
    }

    /**
     * Mark event as discarded and emit to side output.
     * The encrypted ad_token is preserved for debugging in raw_events table.
     */
    private void markAsDiscarded(EnrichedAdEvent event, String reason, Context ctx) {
        event.setDiscarded(true);
        event.setDiscardReason(reason);

        // Emit to side output (discarded stream)
        ctx.output(DISCARDED_EVENTS_TAG, event);

        LOG.debug("Event {} marked as discarded: reason={}", event.getEventId(), reason);
    }

    /**
     * Truncate encrypted token for logging (show first 20 chars for debugging).
     */
    private String truncateToken(String token) {
        if (token == null) return "null";
        if (token.length() <= 20) return token;
        return token.substring(0, 20) + "... (length=" + token.length() + ")";
    }

    @Override
    public void close() throws Exception {
        super.close();
        LOG.info("DecryptAdTokenFunction closed. Total success: {}, Total failures: {}",
                successCounter != null ? successCounter.getCount() : 0,
                failureCounter != null ? failureCounter.getCount() : 0);
    }
}
