package com.flink.attribution.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;

/**
 * Order event - user completed a purchase.
 * Used for attribution to campaigns.
 */
public class OrderEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("event_id")
    private String eventId;

    @JsonProperty("timestamp")
    private Long timestamp;  // Epoch milliseconds

    @JsonProperty("user_id")
    private String userId;

    @JsonProperty("session_id")
    private String sessionId;

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("order_value")
    private BigDecimal orderValue;  // Total order amount

    @JsonProperty("items")
    private List<OrderItem> items;  // Individual products in the order

    // Constructors
    public OrderEvent() {
    }

    public OrderEvent(String eventId, Long timestamp, String userId, String sessionId,
                      String orderId, BigDecimal orderValue, List<OrderItem> items) {
        this.eventId = eventId;
        this.timestamp = timestamp;
        this.userId = userId;
        this.sessionId = sessionId;
        this.orderId = orderId;
        this.orderValue = orderValue;
        this.items = items;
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

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public BigDecimal getOrderValue() {
        return orderValue;
    }

    public void setOrderValue(BigDecimal orderValue) {
        this.orderValue = orderValue;
    }

    public List<OrderItem> getItems() {
        return items;
    }

    public void setItems(List<OrderItem> items) {
        this.items = items;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        OrderEvent that = (OrderEvent) o;
        return Objects.equals(orderId, that.orderId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(orderId);
    }

    @Override
    public String toString() {
        return "OrderEvent{" +
                "eventId='" + eventId + '\'' +
                ", timestamp=" + timestamp +
                ", userId='" + userId + '\'' +
                ", sessionId='" + sessionId + '\'' +
                ", orderId='" + orderId + '\'' +
                ", orderValue=" + orderValue +
                ", items=" + items +
                '}';
    }
}
