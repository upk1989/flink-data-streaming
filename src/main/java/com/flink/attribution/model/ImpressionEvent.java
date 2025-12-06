package com.flink.attribution.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.util.Objects;

/**
 * Impression event - user saw an ad.
 * Contains encrypted ad_token with campaign metadata.
 */
public class ImpressionEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("event_id")
    private String eventId;

    @JsonProperty("timestamp")
    private Long timestamp;  // Epoch milliseconds

    @JsonProperty("user_id")
    private String userId;

    @JsonProperty("session_id")
    private String sessionId;

    @JsonProperty("ad_token")
    private String adToken;  // Encrypted AdTokenData

    @JsonProperty("product_id")
    private String productId;

    // Constructors
    public ImpressionEvent() {
    }

    public ImpressionEvent(String eventId, Long timestamp, String userId,
                           String sessionId, String adToken, String productId) {
        this.eventId = eventId;
        this.timestamp = timestamp;
        this.userId = userId;
        this.sessionId = sessionId;
        this.adToken = adToken;
        this.productId = productId;
    }

    // Getters and Setters
    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public Long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getSessionId() {
        return sessionId;
    }

    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    public String getAdToken() {
        return adToken;
    }

    public void setAdToken(String adToken) {
        this.adToken = adToken;
    }

    public String getProductId() {
        return productId;
    }

    public void setProductId(String productId) {
        this.productId = productId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ImpressionEvent that = (ImpressionEvent) o;
        return Objects.equals(eventId, that.eventId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventId);
    }

    @Override
    public String toString() {
        return "ImpressionEvent{" +
                "eventId='" + eventId + '\'' +
                ", timestamp=" + timestamp +
                ", userId='" + userId + '\'' +
                ", sessionId='" + sessionId + '\'' +
                ", adToken='" + (adToken != null ? adToken.substring(0, Math.min(20, adToken.length())) + "..." : "null") + '\'' +
                ", productId='" + productId + '\'' +
                '}';
    }
}
