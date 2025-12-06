package com.flink.attribution.model;

/**
 * Customer segment for targeting in ad campaigns.
 * Used to match user segments with campaign targeting attributes.
 */
public enum CustomerSegment {
    NEW_CUSTOMER("new_customer"),
    PREMIUM_CUSTOMER("premium_customer");

    private final String value;

    CustomerSegment(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /**
     * Parse string value to enum.
     * @param value String representation
     * @return CustomerSegment enum
     * @throws IllegalArgumentException if value is invalid
     */
    public static CustomerSegment fromString(String value) {
        for (CustomerSegment segment : CustomerSegment.values()) {
            if (segment.value.equalsIgnoreCase(value)) {
                return segment;
            }
        }
        throw new IllegalArgumentException("Invalid customer segment: " + value);
    }

    /**
     * Check if a string value is a valid customer segment.
     * @param value String to validate
     * @return true if valid, false otherwise
     */
    public static boolean isValid(String value) {
        if (value == null) {
            return false;
        }
        for (CustomerSegment segment : CustomerSegment.values()) {
            if (segment.value.equalsIgnoreCase(value)) {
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
