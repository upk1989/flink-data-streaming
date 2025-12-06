package com.flink.attribution.model;

import java.io.Serializable;
import java.util.Objects;

/**
 * Composite key for deduplication of ad events (impressions and clicks).
 *
 * Events with the same deduplication key within a 30-hour window are considered duplicates.
 *
 * Key components:
 * - session_id: User's current session
 * - user_id: User identifier
 * - campaign_id: Campaign that served the ad
 * - placement: Where the ad was shown (homepage_banner, etc.)
 * - pricing_model: How the campaign is billed (CPM, CPC, CPO)
 *
 * Example duplicate scenario:
 * User refreshes page → Same ad shown twice in same session
 * Both events have identical deduplication key → Second is filtered as duplicate
 */
public class DeduplicationKey implements Serializable {
    private static final long serialVersionUID = 1L;

    private String sessionId;
    private String userId;
    private String campaignId;
    private String placement;
    private String pricingModel;

    // Default constructor for serialization
    public DeduplicationKey() {
    }

    public DeduplicationKey(String sessionId, String userId, String campaignId,
                           String placement, String pricingModel) {
        this.sessionId = sessionId;
        this.userId = userId;
        this.campaignId = campaignId;
        this.placement = placement;
        this.pricingModel = pricingModel;
    }

    /**
     * Create deduplication key from EnrichedAdEvent.
     */
    public static DeduplicationKey fromEvent(EnrichedAdEvent event) {
        return new DeduplicationKey(
            event.getSessionId(),
            event.getUserId(),
            event.getCampaignId(),
            event.getPlacement(),
            event.getPricingModel()
        );
    }

    // Getters and Setters
    public String getSessionId() {
        return sessionId;
    }

    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getCampaignId() {
        return campaignId;
    }

    public void setCampaignId(String campaignId) {
        this.campaignId = campaignId;
    }

    public String getPlacement() {
        return placement;
    }

    public void setPlacement(String placement) {
        this.placement = placement;
    }

    public String getPricingModel() {
        return pricingModel;
    }

    public void setPricingModel(String pricingModel) {
        this.pricingModel = pricingModel;
    }

    /**
     * CRITICAL: equals() and hashCode() must be implemented correctly.
     * Flink uses these to partition data across tasks.
     */
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DeduplicationKey that = (DeduplicationKey) o;
        return Objects.equals(sessionId, that.sessionId) &&
                Objects.equals(userId, that.userId) &&
                Objects.equals(campaignId, that.campaignId) &&
                Objects.equals(placement, that.placement) &&
                Objects.equals(pricingModel, that.pricingModel);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sessionId, userId, campaignId, placement, pricingModel);
    }

    @Override
    public String toString() {
        return "DeduplicationKey{" +
                "sessionId='" + sessionId + '\'' +
                ", userId='" + userId + '\'' +
                ", campaignId='" + campaignId + '\'' +
                ", placement='" + placement + '\'' +
                ", pricingModel='" + pricingModel + '\'' +
                '}';
    }
}
