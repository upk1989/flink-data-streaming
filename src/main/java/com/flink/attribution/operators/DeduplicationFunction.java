package com.flink.attribution.operators;

import com.flink.attribution.model.DeduplicationKey;
import com.flink.attribution.model.DeduplicationState;
import com.flink.attribution.model.EnrichedAdEvent;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Deduplication operator for ad events using Flink's keyed state.
 *
 * Filters duplicate impressions/clicks based on deduplication key:
 * (session_id, user_id, campaign_id, placement, pricing_model)
 *
 * Uses a 30-hour deduplication window (24h + 6h buffer for late events).
 *
 * State Management:
 * - Keyed state stores first occurrence (timestamp + event_id)
 * - State TTL: 30 hours (automatic cleanup)
 * - State scoped per deduplication key
 *
 * Main Output: Unique events only
 * Side Output: Duplicate events (marked as duplicate)
 *
 * Metrics Tracked:
 * - duplicates_total - Overall duplicate count
 * - duplicates_by_session - Duplicates per session_id
 * - duplicates_by_campaign - Duplicates per campaign_id
 * - duplicates_by_placement - Duplicates per placement
 *
 * Usage:
 * <pre>
 * KeyedStream<EnrichedAdEvent, DeduplicationKey> keyedStream = validEvents
 *     .keyBy(DeduplicationKey::fromEvent);
 *
 * SingleOutputStreamOperator<EnrichedAdEvent> deduplicated = keyedStream
 *     .process(new DeduplicationFunction())
 *     .name("Deduplication")
 *     .uid("deduplication");
 *
 * // Get unique events
 * DataStream<EnrichedAdEvent> uniqueEvents = deduplicated;
 *
 * // Get duplicates
 * DataStream<EnrichedAdEvent> duplicates = deduplicated
 *     .getSideOutput(DeduplicationFunction.DUPLICATE_EVENTS_TAG);
 * </pre>
 */
public class DeduplicationFunction
    extends KeyedProcessFunction<DeduplicationKey, EnrichedAdEvent, EnrichedAdEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(DeduplicationFunction.class);

    /**
     * Deduplication window: 30 hours (24h + 6h buffer).
     * Events with the same key within this window are considered duplicates.
     */
    private static final Time DEDUPLICATION_TTL = Time.hours(30);

    /**
     * Side output tag for duplicate events.
     */
    public static final OutputTag<EnrichedAdEvent> DUPLICATE_EVENTS_TAG =
        new OutputTag<EnrichedAdEvent>("duplicate-events"){};

    // State: stores first occurrence of each deduplication key
    private transient ValueState<DeduplicationState> firstSeenState;

    // Metrics
    private transient Counter duplicatesTotalCounter;
    private transient Map<String, Counter> duplicatesBySessionCounters;
    private transient Map<String, Counter> duplicatesByCampaignCounters;
    private transient Map<String, Counter> duplicatesByPlacementCounters;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        // Configure state TTL
        StateTtlConfig ttlConfig = StateTtlConfig
            .newBuilder(DEDUPLICATION_TTL)
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)  // Reset TTL on write
            .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)  // Hide expired
            .build();

        // Create state descriptor
        ValueStateDescriptor<DeduplicationState> stateDescriptor = new ValueStateDescriptor<>(
            "first-seen-state",  // State name
            DeduplicationState.class  // State type
        );
        stateDescriptor.enableTimeToLive(ttlConfig);

        // Register state
        firstSeenState = getRuntimeContext().getState(stateDescriptor);

        // Initialize metrics
        MetricGroup metricGroup = getRuntimeContext().getMetricGroup();

        duplicatesTotalCounter = metricGroup.counter("duplicates_total");

        // Maps to track per-dimension counters
        duplicatesBySessionCounters = new HashMap<>();
        duplicatesByCampaignCounters = new HashMap<>();
        duplicatesByPlacementCounters = new HashMap<>();

        LOG.info("DeduplicationFunction initialized with TTL: {}", DEDUPLICATION_TTL);
    }

    @Override
    public void processElement(EnrichedAdEvent event,
                              Context ctx,
                              Collector<EnrichedAdEvent> out) throws Exception {

        String eventId = event.getEventId();
        DeduplicationKey key = DeduplicationKey.fromEvent(event);

        // Skip if already marked as discarded (shouldn't happen, but safety check)
        if (event.isDiscarded()) {
            LOG.warn("Event {} is already marked as discarded, skipping deduplication", eventId);
            out.collect(event);
            return;
        }

        // Check state: have we seen this key before?
        DeduplicationState state = firstSeenState.value();

        if (state == null) {
            // First time seeing this key - NOT a duplicate

            // Store state for this key
            DeduplicationState newState = DeduplicationState.fromEvent(event);
            firstSeenState.update(newState);

            if (LOG.isTraceEnabled()) {
                LOG.trace("First occurrence of key: {}, event_id: {}", key, eventId);
            }

            // Emit to main output
            out.collect(event);

        } else {
            // We've seen this key before - it's a DUPLICATE

            LOG.info("Duplicate detected: event_id={}, duplicate_of={}, key={}, " +
                    "first_seen={}, current_time={}",
                    eventId,
                    state.getFirstEventId(),
                    key,
                    state.getFirstSeenTimestamp(),
                    event.getTimestamp());

            // Mark as duplicate
            event.setDuplicate(true);

            // Track metrics
            trackDuplicateMetrics(event);

            // Emit to side output
            ctx.output(DUPLICATE_EVENTS_TAG, event);
        }
    }

    /**
     * Track duplicate metrics by session, campaign, and placement.
     */
    private void trackDuplicateMetrics(EnrichedAdEvent event) {
        // Total duplicates
        duplicatesTotalCounter.inc();

        // Duplicates by session
        String sessionId = event.getSessionId();
        if (sessionId != null) {
            Counter counter = duplicatesBySessionCounters.computeIfAbsent(
                sessionId,
                id -> getRuntimeContext()
                    .getMetricGroup()
                    .addGroup("session", id)
                    .counter("duplicates")
            );
            counter.inc();
        }

        // Duplicates by campaign
        String campaignId = event.getCampaignId();
        if (campaignId != null) {
            Counter counter = duplicatesByCampaignCounters.computeIfAbsent(
                campaignId,
                id -> getRuntimeContext()
                    .getMetricGroup()
                    .addGroup("campaign", id)
                    .counter("duplicates")
            );
            counter.inc();
        }

        // Duplicates by placement
        String placement = event.getPlacement();
        if (placement != null) {
            Counter counter = duplicatesByPlacementCounters.computeIfAbsent(
                placement,
                p -> getRuntimeContext()
                    .getMetricGroup()
                    .addGroup("placement", p)
                    .counter("duplicates")
            );
            counter.inc();
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        LOG.info("DeduplicationFunction closed. Total duplicates: {}",
                duplicatesTotalCounter != null ? duplicatesTotalCounter.getCount() : 0);
    }
}
