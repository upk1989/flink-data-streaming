package com.flink.attribution.model;

import java.io.Serializable;
import java.util.Objects;

/**
 * State stored for each deduplication key.
 *
 * Tracks the first occurrence of an event to detect duplicates.
 * Stored in Flink's keyed state with 30-hour TTL.
 */
public class DeduplicationState implements Serializable {
    private static final long serialVersionUID = 1L;

    private Long firstSeenTimestamp;  // Epoch milliseconds when first seen
    private String firstEventId;      // Event ID of the first occurrence

    // Default constructor for serialization
    public DeduplicationState() {
    }

    public DeduplicationState(Long firstSeenTimestamp, String firstEventId) {
        this.firstSeenTimestamp = firstSeenTimestamp;
        this.firstEventId = firstEventId;
    }

    /**
     * Create state from the first occurrence of an event.
     */
    public static DeduplicationState fromEvent(EnrichedAdEvent event) {
        return new DeduplicationState(
            event.getTimestamp(),
            event.getEventId()
        );
    }

    // Getters and Setters
    public Long getFirstSeenTimestamp() {
        return firstSeenTimestamp;
    }

    public void setFirstSeenTimestamp(Long firstSeenTimestamp) {
        this.firstSeenTimestamp = firstSeenTimestamp;
    }

    public String getFirstEventId() {
        return firstEventId;
    }

    public void setFirstEventId(String firstEventId) {
        this.firstEventId = firstEventId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DeduplicationState that = (DeduplicationState) o;
        return Objects.equals(firstSeenTimestamp, that.firstSeenTimestamp) &&
                Objects.equals(firstEventId, that.firstEventId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(firstSeenTimestamp, firstEventId);
    }

    @Override
    public String toString() {
        return "DeduplicationState{" +
                "firstSeenTimestamp=" + firstSeenTimestamp +
                ", firstEventId='" + firstEventId + '\'' +
                '}';
    }
}
