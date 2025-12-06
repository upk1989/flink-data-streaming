package com.flink.attribution.model;

/**
 * Product type for catalog enrichment.
 * Determines if a product is a single item or a combo/bundle.
 */
public enum ProductType {
    SINGLE("single"),
    COMBO("combo");

    private final String value;

    ProductType(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    /**
     * Parse string value to enum.
     * @param value String representation
     * @return ProductType enum
     * @throws IllegalArgumentException if value is invalid
     */
    public static ProductType fromString(String value) {
        for (ProductType type : ProductType.values()) {
            if (type.value.equalsIgnoreCase(value)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Invalid product type: " + value);
    }

    @Override
    public String toString() {
        return value;
    }
}
