package com.flink.attribution.operators;

import com.flink.attribution.model.ClickEvent;
import com.flink.attribution.model.EnrichedAdEvent;
import com.flink.attribution.model.ImpressionEvent;
import org.apache.flink.api.common.functions.MapFunction;

/**
 * Helper functions to convert raw events (ImpressionEvent, ClickEvent)
 * to EnrichedAdEvent for unified processing.
 *
 * These are simple map functions that prepare events for the decryption operator.
 */
public class ConvertToEnrichedAdEventFunction {

    /**
     * Convert ImpressionEvent to EnrichedAdEvent.
     *
     * Usage:
     * <pre>
     * DataStream<ImpressionEvent> impressions = ...;
     * DataStream<EnrichedAdEvent> enrichedImpressions = impressions
     *     .map(new ConvertToEnrichedAdEventFunction.FromImpression());
     * </pre>
     */
    public static class FromImpression implements MapFunction<ImpressionEvent, EnrichedAdEvent> {
        @Override
        public EnrichedAdEvent map(ImpressionEvent impression) {
            return EnrichedAdEvent.fromImpression(impression);
        }
    }

    /**
     * Convert ClickEvent to EnrichedAdEvent.
     *
     * Usage:
     * <pre>
     * DataStream<ClickEvent> clicks = ...;
     * DataStream<EnrichedAdEvent> enrichedClicks = clicks
     *     .map(new ConvertToEnrichedAdEventFunction.FromClick());
     * </pre>
     */
    public static class FromClick implements MapFunction<ClickEvent, EnrichedAdEvent> {
        @Override
        public EnrichedAdEvent map(ClickEvent click) {
            return EnrichedAdEvent.fromClick(click);
        }
    }
}
