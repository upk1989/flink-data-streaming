package com.flink.attribution.model;

/**
 * Ad placement locations in the food delivery app.
 * Determines where ads are displayed to users.
 */
public enum Placement {
    HOMEPAGE_BANNER("homepage_banner"),
    RESTAURANT_PAGE_TOP("restaurant_page_top"),
    CHECKOUT_SIDEBAR("checkout_sidebar"),
    SEARCH_RESULTS_SPONSORED("search_results_sponsored"),
    CATEGORY_PROMOTED("category_promoted");

    private final String value;

    Placement(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /**
     * Parse string value to enum.
     * @param value String representation
     * @return Placement enum
     * @throws IllegalArgumentException if value is invalid
     */
    public static Placement fromString(String value) {
        for (Placement placement : Placement.values()) {
            if (placement.value.equalsIgnoreCase(value)) {
                return placement;
            }
        }
        throw new IllegalArgumentException("Invalid placement: " + value);
    }

    /**
     * Check if a string value is a valid placement.
     * @param value String to validate
     * @return true if valid, false otherwise
     */
    public static boolean isValid(String value) {
        if (value == null) {
            return false;
        }
        for (Placement placement : Placement.values()) {
            if (placement.value.equalsIgnoreCase(value)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public String toString() {
        return value;
    }
}
