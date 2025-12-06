package com.flink.attribution.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;

/**
 * Campaign metadata - configuration and targeting for ad campaigns.
 * Consumed from Kafka topic (plaintext, not encrypted).
 *
 * Used for:
 * - Billing calculations (future use case)
 * - Campaign validation
 * - Reporting enrichment
 */
public class CampaignMetadata implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("campaign_id")
    private String campaignId;

    @JsonProperty("campaign_name")
    private String campaignName;

    @JsonProperty("advertiser_id")
    private String advertiserId;

    @JsonProperty("advertiser_name")
    private String advertiserName;

    @JsonProperty("pricing_model")
    private String pricingModel;  // CPM, CPC, CPO

    // Bidding configuration
    @JsonProperty("is_auto_bid")
    private Boolean isAutoBid;  // true = dynamic auction, false = static bid

    @JsonProperty("bid")
    private BigDecimal bid;  // Static bid value (used when isAutoBid = false)

    // Targeting attributes
    @JsonProperty("target_segments")
    private List<String> targetSegments;  // e.g., ["new_customer", "premium_customer"]

    @JsonProperty("target_geo_hashes")
    private List<String> targetGeoHashes;  // e.g., ["9q8yy", "9q9p1"]

    // Campaign settings
    @JsonProperty("budget")
    private BigDecimal budget;

    @JsonProperty("status")
    private String status;  // active, paused, completed

    @JsonProperty("start_date")
    private Long startDate;  // Epoch milliseconds

    @JsonProperty("end_date")
    private Long endDate;  // Epoch milliseconds

    // Constructors
    public CampaignMetadata() {
    }

    public CampaignMetadata(String campaignId, String campaignName, String advertiserId,
                            String advertiserName, String pricingModel, Boolean isAutoBid,
                            BigDecimal bid, List<String> targetSegments,
                            List<String> targetGeoHashes, BigDecimal budget,
                            String status, Long startDate, Long endDate) {
        this.campaignId = campaignId;
        this.campaignName = campaignName;
        this.advertiserId = advertiserId;
        this.advertiserName = advertiserName;
        this.pricingModel = pricingModel;
        this.isAutoBid = isAutoBid;
        this.bid = bid;
        this.targetSegments = targetSegments;
        this.targetGeoHashes = targetGeoHashes;
        this.budget = budget;
        this.status = status;
        this.startDate = startDate;
        this.endDate = endDate;
    }

    // Getters and Setters
    public String getCampaignId() {
        return campaignId;
    }

    public void setCampaignId(String campaignId) {
        this.campaignId = campaignId;
    }

    public String getCampaignName() {
        return campaignName;
    }

    public void setCampaignName(String campaignName) {
        this.campaignName = campaignName;
    }

    public String getAdvertiserId() {
        return advertiserId;
    }

    public void setAdvertiserId(String advertiserId) {
        this.advertiserId = advertiserId;
    }

    public String getAdvertiserName() {
        return advertiserName;
    }

    public void setAdvertiserName(String advertiserName) {
        this.advertiserName = advertiserName;
    }

    public String getPricingModel() {
        return pricingModel;
    }

    public void setPricingModel(String pricingModel) {
        this.pricingModel = pricingModel;
    }

    public Boolean getIsAutoBid() {
        return isAutoBid;
    }

    public void setIsAutoBid(Boolean isAutoBid) {
        this.isAutoBid = isAutoBid;
    }

    public BigDecimal getBid() {
        return bid;
    }

    public void setBid(BigDecimal bid) {
        this.bid = bid;
    }

    public List<String> getTargetSegments() {
        return targetSegments;
    }

    public void setTargetSegments(List<String> targetSegments) {
        this.targetSegments = targetSegments;
    }

    public List<String> getTargetGeoHashes() {
        return targetGeoHashes;
    }

    public void setTargetGeoHashes(List<String> targetGeoHashes) {
        this.targetGeoHashes = targetGeoHashes;
    }

    public BigDecimal getBudget() {
        return budget;
    }

    public void setBudget(BigDecimal budget) {
        this.budget = budget;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public Long getStartDate() {
        return startDate;
    }

    public void setStartDate(Long startDate) {
        this.startDate = startDate;
    }

    public Long getEndDate() {
        return endDate;
    }

    public void setEndDate(Long endDate) {
        this.endDate = endDate;
    }

    // Helper methods
    public PricingModel getPricingModelEnum() {
        return pricingModel != null ? PricingModel.fromString(pricingModel) : null;
    }

    public boolean isActive() {
        return "active".equalsIgnoreCase(status);
    }

    public boolean isWithinDateRange(long timestamp) {
        return timestamp >= startDate && timestamp <= endDate;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CampaignMetadata that = (CampaignMetadata) o;
        return Objects.equals(campaignId, that.campaignId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(campaignId);
    }

    @Override
    public String toString() {
        return "CampaignMetadata{" +
                "campaignId='" + campaignId + '\'' +
                ", campaignName='" + campaignName + '\'' +
                ", advertiserId='" + advertiserId + '\'' +
                ", advertiserName='" + advertiserName + '\'' +
                ", pricingModel='" + pricingModel + '\'' +
                ", isAutoBid=" + isAutoBid +
                ", bid=" + bid +
                ", targetSegments=" + targetSegments +
                ", targetGeoHashes=" + targetGeoHashes +
                ", budget=" + budget +
                ", status='" + status + '\'' +
                ", startDate=" + startDate +
                ", endDate=" + endDate +
                '}';
    }
}
