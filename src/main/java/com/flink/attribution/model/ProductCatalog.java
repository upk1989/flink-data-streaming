package com.flink.attribution.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;

/**
 * Product catalog entry.
 * Used for enrichment and combo product mapping.
 *
 * Example:
 * - Single product: Burger
 * - Combo product: Family Meal (contains Burger + Fries + Drink)
 */
public class ProductCatalog implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("product_id")
    private String productId;

    @JsonProperty("product_name")
    private String productName;

    @JsonProperty("product_type")
    private String productType;  // "single" or "combo"

    @JsonProperty("component_products")
    private List<String> componentProducts;  // For combos: list of component product IDs

    @JsonProperty("category")
    private String category;  // e.g., "Pizza", "Burger", "Beverage"

    @JsonProperty("price")
    private BigDecimal price;

    // Constructors
    public ProductCatalog() {
    }

    public ProductCatalog(String productId, String productName, String productType,
                          List<String> componentProducts, String category, BigDecimal price) {
        this.productId = productId;
        this.productName = productName;
        this.productType = productType;
        this.componentProducts = componentProducts;
        this.category = category;
        this.price = price;
    }

    // Getters and Setters
    public String getProductId() {
        return productId;
    }

    public void setProductId(String productId) {
        this.productId = productId;
    }

    public String getProductName() {
        return productName;
    }

    public void setProductName(String productName) {
        this.productName = productName;
    }

    public String getProductType() {
        return productType;
    }

    public void setProductType(String productType) {
        this.productType = productType;
    }

    public List<String> getComponentProducts() {
        return componentProducts;
    }

    public void setComponentProducts(List<String> componentProducts) {
        this.componentProducts = componentProducts;
    }

    public String getCategory() {
        return category;
    }

    public void setCategory(String category) {
        this.category = category;
    }

    public BigDecimal getPrice() {
        return price;
    }

    public void setPrice(BigDecimal price) {
        this.price = price;
    }

    // Helper methods
    public ProductType getProductTypeEnum() {
        return productType != null ? ProductType.fromString(productType) : null;
    }

    public boolean isCombo() {
        return ProductType.COMBO.getValue().equalsIgnoreCase(productType);
    }

    public boolean isSingle() {
        return ProductType.SINGLE.getValue().equalsIgnoreCase(productType);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ProductCatalog that = (ProductCatalog) o;
        return Objects.equals(productId, that.productId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(productId);
    }

    @Override
    public String toString() {
        return "ProductCatalog{" +
                "productId='" + productId + '\'' +
                ", productName='" + productName + '\'' +
                ", productType='" + productType + '\'' +
                ", componentProducts=" + componentProducts +
                ", category='" + category + '\'' +
                ", price=" + price +
                '}';
    }
}
