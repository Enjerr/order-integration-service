package com.enterprise.integration.model;

import io.quarkus.runtime.annotations.RegisterForReflection;

import java.time.Instant;

/**
 * Respuesta de confirmación devuelta por el endpoint REST POST /api/orders.
 */
@RegisterForReflection
public class OrderAck {

    private String orderId;
    private String status;
    private String routingChannel;
    private Instant timestamp;

    public OrderAck() {
    }

    public OrderAck(String orderId, String status, String routingChannel, Instant timestamp) {
        this.orderId = orderId;
        this.status = status;
        this.routingChannel = routingChannel;
        this.timestamp = timestamp;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getRoutingChannel() {
        return routingChannel;
    }

    public void setRoutingChannel(String routingChannel) {
        this.routingChannel = routingChannel;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }
}
