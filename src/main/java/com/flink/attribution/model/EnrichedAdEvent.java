package com.flink.attribution.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * Enriched ad event (impression or click) after decryption and validation.
 * Contains all original fields plus decrypted ad_token data.
 *
 * Used throughout the Flink pipeline after decryption step.
 */
public class EnrichedAdEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    // Original event fields
    private String eventId;
    private Long timestamp;
    private String userId;
    private String sessionId;
    private String adToken;  // Original encrypted token (kept for logging)
    private String productId;
    private EventType eventType;  // IMPRESSION or CLICK

    // Decrypted from ad_token
    private String campaignId;
    private String pricingModel;
    private BigDecimal microCost;
    private String placement;
    private String advertiserId;
    private String customerSegment;
    private String geoHash;

    // Quality flags
    private boolean isDiscarded;
    private boolean isDuplicate;
    private String discardReason;

    // Constructors
    public EnrichedAdEvent() {
    }

    /**
     * Create from ImpressionEvent.
     */
    public static EnrichedAdEvent fromImpression(ImpressionEvent impression) {
        EnrichedAdEvent event = new EnrichedAdEvent();
        event.setEventId(impression.getEventId());
        event.setTimestamp(impression.getTimestamp());
        event.setUserId(impression.getUserId());
        event.setSessionId(impression.getSessionId());
        event.setAdToken(impression.getAdToken());
        event.setProductId(impression.getProductId());
        event.setEventType(EventType.IMPRESSION);
        event.setDiscarded(false);
        event.setDuplicate(false);
        return event;
    }

    /**
     * Create from ClickEvent.
     */
    public static EnrichedAdEvent fromClick(ClickEvent click) {
        EnrichedAdEvent event = new EnrichedAdEvent();
        event.setEventId(click.getEventId());
        event.setTimestamp(click.getTimestamp());
        event.setUserId(click.getUserId());
        event.setSessionId(click.getSessionId());
        event.setAdToken(click.getAdToken());
        event.setProductId(click.getProductId());
        event.setEventType(EventType.CLICK);
        event.setDiscarded(false);
        event.setDuplicate(false);
        return event;
    }

    /**
     * Apply decrypted ad_token data to this event.
     */
    public void applyAdTokenData(AdTokenData tokenData) {
        this.campaignId = tokenData.getCampaignId();
        this.pricingModel = tokenData.getPricingModel();
        this.microCost = tokenData.getMicroCost();
        this.placement = tokenData.getPlacement();
        this.advertiserId = tokenData.getAdvertiserId();
        this.customerSegment = tokenData.getCustomerSegment();
        this.geoHash = tokenData.getGeoHash();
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

    public EventType getEventType() {
        return eventType;
    }

    public void setEventType(EventType eventType) {
        this.eventType = eventType;
    }

    public String getCampaignId() {
        return campaignId;
    }

    public void setCampaignId(String campaignId) {
        this.campaignId = campaignId;
    }

    public String getPricingModel() {
        return pricingModel;
    }

    public void setPricingModel(String pricingModel) {
        this.pricingModel = pricingModel;
    }

    public BigDecimal getMicroCost() {
        return microCost;
    }

    public void setMicroCost(BigDecimal microCost) {
        this.microCost = microCost;
    }

    public String getPlacement() {
        return placement;
    }

    public void setPlacement(String placement) {
        this.placement = placement;
    }

    public String getAdvertiserId() {
        return advertiserId;
    }

    public void setAdvertiserId(String advertiserId) {
        this.advertiserId = advertiserId;
    }

    public String getCustomerSegment() {
        return customerSegment;
    }

    public void setCustomerSegment(String customerSegment) {
        this.customerSegment = customerSegment;
    }

    public String getGeoHash() {
        return geoHash;
    }

    public void setGeoHash(String geoHash) {
        this.geoHash = geoHash;
    }

    public boolean isDiscarded() {
        return isDiscarded;
    }

    public void setDiscarded(boolean discarded) {
        isDiscarded = discarded;
    }

    public boolean isDuplicate() {
        return isDuplicate;
    }

    public void setDuplicate(boolean duplicate) {
        isDuplicate = duplicate;
    }

    public String getDiscardReason() {
        return discardReason;
    }

    public void setDiscardReason(String discardReason) {
        this.discardReason = discardReason;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        EnrichedAdEvent that = (EnrichedAdEvent) o;
        return Objects.equals(eventId, that.eventId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventId);
    }

    @Override
    public String toString() {
        return "EnrichedAdEvent{" +
                "eventId='" + eventId + '\'' +
                ", eventType=" + eventType +
                ", timestamp=" + timestamp +
                ", userId='" + userId + '\'' +
                ", sessionId='" + sessionId + '\'' +
                ", campaignId='" + campaignId + '\'' +
                ", pricingModel='" + pricingModel + '\'' +
                ", placement='" + placement + '\'' +
                ", isDiscarded=" + isDiscarded +
                ", isDuplicate=" + isDuplicate +
                '}';
    }
}
