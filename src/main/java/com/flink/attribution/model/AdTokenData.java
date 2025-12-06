package com.flink.attribution.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * Ad token data - encrypted payload in impression/click events.
 * Contains campaign metadata and user targeting information.
 *
 * This data is encrypted by the ad server and decrypted by Flink
 * to prevent tampering and protect sensitive bidding/targeting data.
 */
public class AdTokenData implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("campaign_id")
    private String campaignId;

    @JsonProperty("pricing_model")
    private String pricingModel;  // Will be converted to PricingModel enum

    @JsonProperty("micro_cost")
    private BigDecimal microCost;  // Dynamic (auto-bid) or static (campaign bid)

    @JsonProperty("placement")
    private String placement;  // Will be converted to Placement enum

    @JsonProperty("advertiser_id")
    private String advertiserId;

    @JsonProperty("customer_segment")
    private String customerSegment;  // Will be converted to CustomerSegment enum

    @JsonProperty("geo_hash")
    private String geoHash;  // Precision 5 (neighborhood level)

    // Constructors
    public AdTokenData() {
    }

    public AdTokenData(String campaignId, String pricingModel, BigDecimal microCost,
                       String placement, String advertiserId, String customerSegment,
                       String geoHash) {
        this.campaignId = campaignId;
        this.pricingModel = pricingModel;
        this.microCost = microCost;
        this.placement = placement;
        this.advertiserId = advertiserId;
        this.customerSegment = customerSegment;
        this.geoHash = geoHash;
    }

    // Getters and Setters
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

    // Helper methods for enum conversion
    @JsonIgnore
    public PricingModel getPricingModelEnum() {
        return pricingModel != null ? PricingModel.fromString(pricingModel) : null;
    }

    @JsonIgnore
    public Placement getPlacementEnum() {
        return placement != null ? Placement.fromString(placement) : null;
    }

    @JsonIgnore
    public CustomerSegment getCustomerSegmentEnum() {
        return customerSegment != null ? CustomerSegment.fromString(customerSegment) : null;
    }

    /**
     * Validate all fields in the ad token data.
     * @return true if all fields are valid
     */
    @JsonIgnore
    public boolean isValid() {
        return campaignId != null && !campaignId.isEmpty()
                && PricingModel.fromString(pricingModel) != null
                && microCost != null && microCost.compareTo(BigDecimal.ZERO) > 0
                && Placement.isValid(placement)
                && advertiserId != null && !advertiserId.isEmpty()
                && CustomerSegment.isValid(customerSegment)
                && geoHash != null && geoHash.length() == 5;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        AdTokenData that = (AdTokenData) o;
        return Objects.equals(campaignId, that.campaignId) &&
                Objects.equals(pricingModel, that.pricingModel) &&
                Objects.equals(microCost, that.microCost) &&
                Objects.equals(placement, that.placement) &&
                Objects.equals(advertiserId, that.advertiserId) &&
                Objects.equals(customerSegment, that.customerSegment) &&
                Objects.equals(geoHash, that.geoHash);
    }

    @Override
    public int hashCode() {
        return Objects.hash(campaignId, pricingModel, microCost, placement,
                advertiserId, customerSegment, geoHash);
    }

    @Override
    public String toString() {
        return "AdTokenData{" +
                "campaignId='" + campaignId + '\'' +
                ", pricingModel='" + pricingModel + '\'' +
                ", microCost=" + microCost +
                ", placement='" + placement + '\'' +
                ", advertiserId='" + advertiserId + '\'' +
                ", customerSegment='" + customerSegment + '\'' +
                ", geoHash='" + geoHash + '\'' +
                '}';
    }
}
