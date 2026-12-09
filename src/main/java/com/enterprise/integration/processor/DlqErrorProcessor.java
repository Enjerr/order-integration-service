package com.enterprise.integration.processor;

import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.jboss.logging.Logger;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

/**
 * Procesador de Dead Letter Channel (DLQ): captura la excepción exhaustiva tras los reintentos,
 * registra la traza completa y almacena el evento fallido en la tabla DLQ_EVENTS de H2.
 */
@ApplicationScoped
@Named("dlqErrorProcessor")
public class DlqErrorProcessor implements Processor {

    private static final Logger LOG = Logger.getLogger(DlqErrorProcessor.class);

    @Inject
    DataSource dataSource;

    @PostConstruct
    void initSchema() {
        String createDlqSql = """
                CREATE TABLE IF NOT EXISTS DLQ_EVENTS (
                    EVENT_ID VARCHAR(64) PRIMARY KEY,
                    EXCHANGE_ID VARCHAR(128),
                    FAILED_ENDPOINT VARCHAR(255),
                    PAYLOAD CLOB,
                    ERROR_MESSAGE VARCHAR(1024),
                    STACK_TRACE CLOB,
                    CREATED_AT TIMESTAMP NOT NULL
                )
                """;
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute(createDlqSql);
            LOG.info("Esquema H2 inicializado correctamente (tabla DLQ_EVENTS).");
        } catch (SQLException e) {
            throw new IllegalStateException("Error inicializando la tabla DLQ_EVENTS en H2", e);
        }
    }

    @Override
    public void process(Exchange exchange) throws Exception {
        Throwable cause = exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Throwable.class);
        String failedEndpoint = exchange.getProperty(Exchange.FAILURE_ENDPOINT, String.class);
        String payload = exchange.getIn().getBody(String.class);

        String errorMessage = (cause != null && cause.getMessage() != null)
                ? cause.getMessage()
                : "Error desconocido durante el procesamiento";
        String stackTrace = extractStackTrace(cause);

        LOG.errorf("DLQ activado | ExchangeId=%s | EndpointFallido=%s | Causa=%s%nTraza:%n%s",
                exchange.getExchangeId(), failedEndpoint, errorMessage, stackTrace);

        String insertSql = """
                INSERT INTO DLQ_EVENTS (EVENT_ID, EXCHANGE_ID, FAILED_ENDPOINT, PAYLOAD, ERROR_MESSAGE, STACK_TRACE, CREATED_AT)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(insertSql)) {
            ps.setString(1, UUID.randomUUID().toString());
            ps.setString(2, exchange.getExchangeId());
            ps.setString(3, failedEndpoint);
            ps.setString(4, payload);
            ps.setString(5, truncate(errorMessage, 1024));
            ps.setString(6, stackTrace);
            ps.setTimestamp(7, Timestamp.from(Instant.now()));
            ps.executeUpdate();
        }

        exchange.getIn().setHeader("X-DLQ-Error-Message", errorMessage);
        exchange.getIn().setHeader("X-DLQ-StackTrace", stackTrace);
    }

    private static String extractStackTrace(Throwable throwable) {
        if (throwable == null) {
            return "Sin stack trace disponible";
        }
        StringWriter sw = new StringWriter();
        throwable.printStackTrace(new PrintWriter(sw));
        return sw.toString();
    }

    private static String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }
}
