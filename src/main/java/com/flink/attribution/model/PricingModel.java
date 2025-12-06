package com.flink.attribution.model;

/**
 * Pricing model for ad campaigns.
 * Determines how advertisers are charged and attribution windows.
 *
 * - CPM (Cost Per Mille): Charged per 1000 impressions, 3-day attribution window
 * - CPC (Cost Per Click): Charged per click, 3-day attribution window
 * - CPO (Cost Per Order): Charged per order, in-session attribution window
 */
public enum PricingModel {
    CPM("CPM"),
    CPC("CPC"),
    CPO("CPO");

    private final String value;

    PricingModel(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /**
     * Parse string value to enum.
     * @param value String representation
     * @return PricingModel enum
     * @throws IllegalArgumentException if value is invalid
     */
    public static PricingModel fromString(String value) {
        for (PricingModel model : PricingModel.values()) {
            if (model.value.equalsIgnoreCase(value)) {
                return model;
            }
        }
        throw new IllegalArgumentException("Invalid pricing model: " + value);
    }

    /**
     * Get attribution window in milliseconds for this pricing model.
     * @return Attribution window duration
     */
    public long getAttributionWindowMillis() {
        switch (this) {
            case CPM:
            case CPC:
                return 3 * 24 * 60 * 60 * 1000L; // 3 days
            case CPO:
                return 0; // In-session only (handled separately)
            default:
                return 0;
        }
    }

    @Override
    public String toString() {
        return value;
    }
}
