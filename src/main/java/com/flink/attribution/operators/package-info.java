/**
 * Flink operators for the ad attribution pipeline.
 *
 * <h2>Complete Pipeline Example</h2>
 *
 * <pre>
 * // 1. Read impressions and clicks from Kafka
 * DataStream<ImpressionEvent> impressions = env
 *     .addSource(new FlinkKafkaConsumer<>("impressions", ...));
 *
 * DataStream<ClickEvent> clicks = env
 *     .addSource(new FlinkKafkaConsumer<>("clicks", ...));
 *
 * // 2. Convert to EnrichedAdEvent
 * DataStream<EnrichedAdEvent> enrichedImpressions = impressions
 *     .map(new ConvertToEnrichedAdEventFunction.FromImpression())
 *     .name("Convert Impressions")
 *     .uid("convert-impressions");
 *
 * DataStream<EnrichedAdEvent> enrichedClicks = clicks
 *     .map(new ConvertToEnrichedAdEventFunction.FromClick())
 *     .name("Convert Clicks")
 *     .uid("convert-clicks");
 *
 * // 3. Union both streams
 * DataStream<EnrichedAdEvent> allAdEvents = enrichedImpressions
 *     .union(enrichedClicks)
 *     .name("Union Ad Events")
 *     .uid("union-ad-events");
 *
 * // 4. Decrypt ad_token (unified operator)
 * SingleOutputStreamOperator<EnrichedAdEvent> decryptedStream = allAdEvents
 *     .process(new DecryptAdTokenFunction())
 *     .name("Decrypt Ad Token")
 *     .uid("decrypt-ad-token");
 *
 * // 5. Get valid decrypted events (main output)
 * DataStream<EnrichedAdEvent> validEvents = decryptedStream;
 *
 * // 6. Get discarded events (side output - decryption failures)
 * DataStream<EnrichedAdEvent> discardedEvents = decryptedStream
 *     .getSideOutput(DecryptAdTokenFunction.DISCARDED_EVENTS_TAG);
 *
 * // 7. Deduplicate events (keyed by session, user, campaign, placement, pricing_model)
 * KeyedStream<EnrichedAdEvent, DeduplicationKey> keyedStream = validEvents
 *     .filter(event -> !event.isDiscarded())
 *     .keyBy(DeduplicationKey::fromEvent);
 *
 * SingleOutputStreamOperator<EnrichedAdEvent> deduplicatedStream = keyedStream
 *     .process(new DeduplicationFunction())
 *     .name("Deduplication")
 *     .uid("deduplication");
 *
 * // 8. Get unique events (main output)
 * DataStream<EnrichedAdEvent> uniqueEvents = deduplicatedStream;
 *
 * // 9. Get duplicate events (side output)
 * DataStream<EnrichedAdEvent> duplicateEvents = deduplicatedStream
 *     .getSideOutput(DeduplicationFunction.DUPLICATE_EVENTS_TAG);
 *
 * // 10. Continue processing unique events
 * uniqueEvents
 *     .process(new ValidationFunction())  // Next operator
 *     ...
 *
 * // 11. Sink discarded and duplicate events to ClickHouse raw_events table
 * discardedEvents
 *     .union(duplicateEvents)
 *     .addSink(new ClickHouseRawEventsSink());
 * </pre>
 *
 * <h2>Operator Flow</h2>
 *
 * <pre>
 * Impressions ──┐
 *               ├─→ Union ──→ DecryptAdTokenFunction ──┬─→ Valid Events ──→ keyBy() ──→ DeduplicationFunction ──┬─→ Unique Events ──→ Next Operator
 * Clicks ───────┘                                       │                                                        │
 *                                                       │                                                        └─→ Duplicates ──┐
 *                                                       └─→ Discarded Events ────────────────────────────────────────────────────┴─→ Raw Events Sink
 * </pre>
 *
 * <h2>Keyed State Example</h2>
 *
 * The DeduplicationFunction demonstrates Flink's keyed state:
 *
 * <pre>
 * // Events are partitioned by deduplication key
 * Task 1 handles:
 *   key=(session1, user1, campaign1, homepage, CPC) → state: {timestamp, event_id}
 *   key=(session2, user2, campaign2, sidebar, CPM)  → state: {timestamp, event_id}
 *
 * Task 2 handles:
 *   key=(session3, user3, campaign1, homepage, CPC) → state: {timestamp, event_id}
 *
 * When duplicate arrives:
 *   - Same key routes to same task
 *   - State lookup finds first occurrence
 *   - Event marked as duplicate
 *   - Emitted to side output
 * </pre>
 *
 * <h2>Metrics</h2>
 *
 * <h3>DecryptAdTokenFunction:</h3>
 * <ul>
 *   <li><code>decryption_success</code> - Count of successfully decrypted events</li>
 *   <li><code>decryption_failure</code> - Count of failed decryption attempts</li>
 * </ul>
 *
 * <h3>DeduplicationFunction:</h3>
 * <ul>
 *   <li><code>duplicates_total</code> - Total duplicate count</li>
 *   <li><code>session.&lt;session_id&gt;.duplicates</code> - Duplicates per session</li>
 *   <li><code>campaign.&lt;campaign_id&gt;.duplicates</code> - Duplicates per campaign</li>
 *   <li><code>placement.&lt;placement&gt;.duplicates</code> - Duplicates per placement</li>
 * </ul>
 *
 * Access metrics via Flink Web UI or export to monitoring systems (Prometheus, Grafana).
 *
 * @see com.flink.attribution.operators.DecryptAdTokenFunction
 * @see com.flink.attribution.operators.DeduplicationFunction
 * @see com.flink.attribution.operators.ConvertToEnrichedAdEventFunction
 */
package com.flink.attribution.operators;
