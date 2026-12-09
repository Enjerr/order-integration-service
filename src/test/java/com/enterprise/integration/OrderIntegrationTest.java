package com.enterprise.integration;

import com.enterprise.integration.model.Order;
import com.enterprise.integration.model.OrderType;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import jakarta.inject.Inject;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.quarkus.test.CamelQuarkusTestSupport;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.concurrent.atomic.AtomicInteger;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests de integración con CamelQuarkusTestSupport y AdviceWith para verificar:
 * - Ingesta REST + Wire Tap + Content-Based Router (PRIORITY vs STANDARD)
 * - Validación Bean Validation (HTTP 400)
 * - Resiliencia: 3 reintentos con exponential backoff y envío final a DLQ
 */
@QuarkusTest
public class OrderIntegrationTest extends CamelQuarkusTestSupport {

    @Inject
    DataSource dataSource;

    @Test
    void testRestContentBasedRoutingAndWireTap() throws Exception {
        AdviceWith.adviceWith(context, "order-audit-wiretap-route", a ->
                a.weaveAddLast().to("mock:auditLog"));

        AdviceWith.adviceWith(context, "priority-orders-consumer-route", a ->
                a.interceptSendToEndpoint("direct:processOrder")
                        .skipSendToOriginalEndpoint()
                        .to("mock:priorityProcessed"));

        AdviceWith.adviceWith(context, "standard-orders-consumer-route", a ->
                a.interceptSendToEndpoint("direct:processOrder")
                        .skipSendToOriginalEndpoint()
                        .to("mock:standardProcessed"));

        MockEndpoint auditMock = getMockEndpoint("mock:auditLog");
        MockEndpoint priorityMock = getMockEndpoint("mock:priorityProcessed");
        MockEndpoint standardMock = getMockEndpoint("mock:standardProcessed");

        auditMock.expectedMessageCount(2);
        priorityMock.expectedMessageCount(1);
        standardMock.expectedMessageCount(1);

        // Enviar pedido PRIORITY
        given()
                .contentType(ContentType.JSON)
                .body("""
                        {"id":"ORD-101","cliente":"Banco Central","importe":5000.00,"tipo":"PRIORITY"}
                        """)
                .when()
                .post("/api/orders")
                .then()
                .statusCode(202)
                .body("orderId", equalTo("ORD-101"))
                .body("status", equalTo("ACCEPTED"))
                .body("routingChannel", equalTo("seda:priorityOrders"));

        // Enviar pedido STANDARD
        given()
                .contentType(ContentType.JSON)
                .body("""
                        {"id":"ORD-102","cliente":"Tienda Local","importe":120.00,"tipo":"STANDARD"}
                        """)
                .when()
                .post("/api/orders")
                .then()
                .statusCode(202)
                .body("orderId", equalTo("ORD-102"))
                .body("status", equalTo("ACCEPTED"))
                .body("routingChannel", equalTo("seda:standardOrders"));

        MockEndpoint.assertIsSatisfied(context);
    }

    @Test
    void testRestValidationFailureReturns400() {
        given()
                .contentType(ContentType.JSON)
                .body("""
                        {"id":"","cliente":"","importe":-10.0,"tipo":"STANDARD"}
                        """)
                .when()
                .post("/api/orders")
                .then()
                .statusCode(400)
                .body("error", equalTo("VALIDATION_ERROR"));
    }

    @Test
    void testExternalEndpointFailureRetriesAndRoutesToDlq() throws Exception {
        AtomicInteger attempts = new AtomicInteger(0);

        // Mockear el endpoint HTTP externo para simular un fallo persistente
        AdviceWith.adviceWith(context, "external-notification-route", a ->
                a.interceptSendToEndpoint("http*")
                        .skipSendToOriginalEndpoint()
                        .process(exchange -> {
                            attempts.incrementAndGet();
                            throw new RuntimeException("External ERP Timeout");
                        }));

        AdviceWith.adviceWith(context, "order-dlq-route", a ->
                a.weaveAddLast().to("mock:dlq"));

        MockEndpoint dlqMock = getMockEndpoint("mock:dlq");
        dlqMock.expectedMessageCount(1);

        Order failingOrder = new Order("ORD-FAIL-1", "Cliente Resiliencia", new BigDecimal("999.99"), OrderType.PRIORITY);
        template.sendBody("direct:processOrder", failingOrder);

        dlqMock.assertIsSatisfied();

        // 1 intento inicial + 3 reintentos = 4 ejecuciones totales
        assertEquals(4, attempts.get(), "Debe ejecutar 1 intento inicial + 3 reintentos");

        String dlqError = dlqMock.getExchanges().get(0).getIn().getHeader("X-DLQ-Error-Message", String.class);
        assertTrue(dlqError != null && dlqError.contains("External ERP Timeout"),
                "La cabecera DLQ debe contener el mensaje de la excepción");

        // Verificar que se registró el evento en la tabla DLQ_EVENTS de H2
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT COUNT(*) FROM DLQ_EVENTS WHERE ERROR_MESSAGE LIKE ?");) {
            ps.setString(1, "%External ERP Timeout%");
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next() && rs.getInt(1) >= 1, "Debe existir el registro en DLQ_EVENTS");
            }
        }
    }
}
