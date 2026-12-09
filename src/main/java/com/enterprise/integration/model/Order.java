package com.enterprise.integration.model;

import io.quarkus.runtime.annotations.RegisterForReflection;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

/**
 * DTO principal que representa un pedido recibido vía REST o lote de ficheros.
 */
@RegisterForReflection
public class Order {

    @NotBlank(message = "El campo 'id' es obligatorio")
    private String id;

    @NotBlank(message = "El campo 'cliente' es obligatorio")
    private String cliente;

    @NotNull(message = "El campo 'importe' es obligatorio")
    @Positive(message = "El campo 'importe' debe ser mayor que cero")
    private BigDecimal importe;

    @NotNull(message = "El campo 'tipo' es obligatorio (STANDARD o PRIORITY)")
    private OrderType tipo;

    public Order() {
    }

    public Order(String id, String cliente, BigDecimal importe, OrderType tipo) {
        this.id = id;
        this.cliente = cliente;
        this.importe = importe;
        this.tipo = tipo;
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getCliente() {
        return cliente;
    }

    public void setCliente(String cliente) {
        this.cliente = cliente;
    }

    public BigDecimal getImporte() {
        return importe;
    }

    public void setImporte(BigDecimal importe) {
        this.importe = importe;
    }

    public OrderType getTipo() {
        return tipo;
    }

    public void setTipo(OrderType tipo) {
        this.tipo = tipo;
    }

    @Override
    public String toString() {
        return "Order{id='%s', cliente='%s', importe=%s, tipo=%s}"
                .formatted(id, cliente, importe, tipo);
    }
}
