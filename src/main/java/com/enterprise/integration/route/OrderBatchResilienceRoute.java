package com.enterprise.integration.route;

import com.enterprise.integration.model.Order;
import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.dataformat.JsonLibrary;

/**
 * Ruta de transformación por lotes, persistencia y resiliencia:
 * - Dead Letter Channel con 3 reintentos y exponential backoff
 * - Splitter línea por línea desde carpeta local (file:input/orders?noop=true)
 * - Unmarshalling JSON a DTO Order con Jackson
 * - Persistencia en H2 + notificación HTTP externa simulada
 */
@ApplicationScoped
public class OrderBatchResilienceRoute extends RouteBuilder {

    @Override
    public void configure() {
        // EIP: Dead Letter Channel con 3 reintentos y Exponential Backoff
        errorHandler(deadLetterChannel("direct:dlq")
                .maximumRedeliveries(3)
                .redeliveryDelay("{{order.retry.delay-ms:1000}}")
                .backOffMultiplier(2.0)
                .useExponentialBackOff()
                .retryAttemptedLogLevel(LoggingLevel.WARN)
                .retriesExhaustedLogLevel(LoggingLevel.ERROR)
                .logStackTrace(true)
                .logExhaustedMessageHistory(true));

        // Cola de errores (DLQ): registra la traza y persiste el evento fallido en H2
        from("direct:dlq")
                .routeId("order-dlq-route")
                .process("dlqErrorProcessor")
                .to("log:dlq?level=ERROR&showCaughtException=true");

        // EIP: Splitter - consumo de ficheros de lote línea por línea y transformación con Jackson
        from("file:{{order.input.dir:input/orders}}?noop=true&include=.*\\.(json|jsonl)&delay=5000")
                .routeId("order-batch-file-route")
                .log("Iniciando procesamiento del fichero de lote: ${header.CamelFileName}")
                .split(body().tokenize("\n")).streaming()
                    .filter(simple("${body.trim().length()} > 0"))
                    .unmarshal().json(JsonLibrary.Jackson, Order.class)
                    .to("bean-validator://batchOrderValidation")
                    .to("direct:processOrder")
                .end()
                .log("Finalizado procesamiento del fichero: ${header.CamelFileName}");

        // Flujo común de procesamiento: persistencia en H2 + llamada HTTP externa
        from("direct:processOrder")
                .routeId("order-processing-route")
                .process("orderPersistenceProcessor")
                .to("direct:externalNotification");

        // Envío al servicio HTTP externo (ERP / Facturación)
        from("direct:externalNotification")
                .routeId("external-notification-route")
                .marshal().json(JsonLibrary.Jackson)
                .setHeader(Exchange.HTTP_METHOD, constant("POST"))
                .setHeader(Exchange.CONTENT_TYPE, constant("application/json"))
                .toD("{{order.external.url:http://localhost:8080/mock-erp/orders}}")
                .log("Notificación externa completada. Respuesta: ${body}");

        // Endpoint HTTP simulado para pruebas locales sin dependencias externas
        // Si el ID del pedido comienza por "ERR-", devuelve HTTP 500 para ejercitar el Retry + DLQ
        rest("/mock-erp")
                .post("/orders")
                .consumes("application/json")
                .produces("application/json")
                .to("direct:mockErpHandler");

        from("direct:mockErpHandler")
                .routeId("mock-erp-handler-route")
                .choice()
                    .when(simple("${body[id]} starts with 'ERR-'"))
                        .log(LoggingLevel.WARN, "[MOCK-ERP] Simulando fallo 500 para pedido ${body[id]}")
                        .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(500))
                        .setBody(constant("{\"status\":\"ERP_INTERNAL_ERROR\"}"))
                    .otherwise()
                        .log("[MOCK-ERP] Pedido recibido correctamente en ERP externo: ${body[id]}")
                        .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(200))
                        .setBody(constant("{\"status\":\"ERP_OK\"}"))
                .end();
    }
}
