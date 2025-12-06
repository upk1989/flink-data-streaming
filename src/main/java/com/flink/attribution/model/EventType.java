package com.flink.attribution.model;

/**
 * Types of events in the ad attribution pipeline.
 */
public enum EventType {
    IMPRESSION("impression"),
    CLICK("click"),
    PRODUCT_VIEW("product_view"),
    ADD_TO_CART("add_to_cart"),
    ORDER("order");

    private final String value;

    EventType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /**
     * Parse string value to enum.
     * @param value String representation
     * @return EventType enum
     * @throws IllegalArgumentException if value is invalid
     */
    public static EventType fromString(String value) {
        for (EventType type : EventType.values()) {
            if (type.value.equalsIgnoreCase(value)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Invalid event type: " + value);
    }

    @Override
    public String toString() {
        return value;
    }
}
