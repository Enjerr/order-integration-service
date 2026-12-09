package com.enterprise.integration.route;

import com.enterprise.integration.model.Order;
import com.enterprise.integration.model.OrderAck;
import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.bean.validator.BeanValidationException;
import org.apache.camel.model.rest.RestBindingMode;

import java.time.Instant;
import java.util.Map;

/**
 * Ruta de ingesta REST que implementa los patrones EIP:
 * - Bean Validation a la entrada
 * - Wire Tap hacia auditoría asíncrona (direct:auditLog)
 * - Content-Based Router (choice) según tipo de pedido (PRIORITY vs STANDARD)
 */
@ApplicationScoped
public class OrderRestIngestionRoute extends RouteBuilder {

    @Override
    public void configure() {
        // Configuración REST con Platform HTTP y binding JSON automático
        restConfiguration()
                .component("platform-http")
                .bindingMode(RestBindingMode.json)
                .dataFormatProperty("prettyPrint", "true");

        // Manejo explícito de errores de validación (HTTP 400 Bad Request)
        onException(BeanValidationException.class)
                .handled(true)
                .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400))
                .process(exchange -> {
                    BeanValidationException ex = exchange.getProperty(Exchange.EXCEPTION_CAUGHT, BeanValidationException.class);
                    String details = ex != null ? ex.getMessage() : "Error de validación";
                    exchange.getIn().setBody(Map.of(
                            "error", "VALIDATION_ERROR",
                            "message", details,
                            "timestamp", Instant.now().toString()
                    ));
                });

        // Endpoint REST: POST /api/orders
        rest("/api/orders")
                .description("API de ingesta de pedidos empresariales")
                .post()
                    .consumes("application/json")
                    .produces("application/json")
                    .type(Order.class)
                    .outType(OrderAck.class)
                    .to("direct:ingestOrder");

        // Flujo principal de ingesta
        from("direct:ingestOrder")
                .routeId("order-rest-ingestion-route")
                .log("Petición REST recibida para pedido: ${body}")
                .to("bean-validator://orderValidation")
                // EIP: Wire Tap - registro de auditoría asíncrono sin bloquear el flujo principal
                .wireTap("direct:auditLog")
                // EIP: Content-Based Router
                .choice()
                    .when(simple("${body.tipo.name()} == 'PRIORITY'"))
                        .log("Enrutando pedido ${body.id} al canal de ALTA PRIORIDAD")
                        .to("seda:priorityOrders?waitForTaskToComplete=Never")
                        .process(exchange -> {
                            Order order = exchange.getIn().getBody(Order.class);
                            exchange.getIn().setBody(new OrderAck(
                                    order.getId(),
                                    "ACCEPTED",
                                    "seda:priorityOrders",
                                    Instant.now()
                            ));
                        })
                    .otherwise()
                        .log("Enrutando pedido ${body.id} al canal ESTÁNDAR")
                        .to("seda:standardOrders?waitForTaskToComplete=Never")
                        .process(exchange -> {
                            Order order = exchange.getIn().getBody(Order.class);
                            exchange.getIn().setBody(new OrderAck(
                                    order.getId(),
                                    "ACCEPTED",
                                    "seda:standardOrders",
                                    Instant.now()
                            ));
                        })
                .end()
                .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(202));

        // Canal de auditoría asíncrono (Wire Tap target)
        from("direct:auditLog")
                .routeId("order-audit-wiretap-route")
                .log("[AUDIT] Pedido registrado de forma asíncrona | ID=${body.id} | Cliente=${body.cliente} | Importe=${body.importe} | Tipo=${body.tipo}");

        // Consumidor de alta prioridad (con mayor concurrencia)
        from("seda:priorityOrders?concurrentConsumers=2")
                .routeId("priority-orders-consumer-route")
                .log("[PRIORITY] Procesando pedido urgente: ${body.id}")
                .to("direct:processOrder");

        // Consumidor de flujo estándar
        from("seda:standardOrders")
                .routeId("standard-orders-consumer-route")
                .log("[STANDARD] Procesando pedido normal: ${body.id}")
                .to("direct:processOrder");
    }
}
