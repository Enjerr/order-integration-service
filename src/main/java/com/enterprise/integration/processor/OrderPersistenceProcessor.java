package com.enterprise.integration.processor;

import com.enterprise.integration.model.Order;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.jboss.logging.Logger;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;

/**
 * Procesador encargado de persistir los pedidos validados en la base de datos H2 en memoria.
 */
@ApplicationScoped
@Named("orderPersistenceProcessor")
public class OrderPersistenceProcessor implements Processor {

    private static final Logger LOG = Logger.getLogger(OrderPersistenceProcessor.class);

    @Inject
    DataSource dataSource;

    @PostConstruct
    void initSchema() {
        String createOrdersSql = """
                CREATE TABLE IF NOT EXISTS ORDERS (
                    ID VARCHAR(64) PRIMARY KEY,
                    CLIENTE VARCHAR(255) NOT NULL,
                    IMPORTE DECIMAL(15, 2) NOT NULL,
                    TIPO VARCHAR(32) NOT NULL,
                    PROCESSED_AT TIMESTAMP NOT NULL
                )
                """;
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            stmt.execute(createOrdersSql);
            LOG.info("Esquema H2 inicializado correctamente (tabla ORDERS).");
        } catch (SQLException e) {
            throw new IllegalStateException("Error inicializando la tabla ORDERS en H2", e);
        }
    }

    @Override
    public void process(Exchange exchange) throws Exception {
        Order order = exchange.getIn().getBody(Order.class);
        if (order == null) {
            throw new IllegalArgumentException("El cuerpo del mensaje no contiene un objeto Order válido");
        }

        String upsertSql = """
                MERGE INTO ORDERS (ID, CLIENTE, IMPORTE, TIPO, PROCESSED_AT)
                KEY (ID) VALUES (?, ?, ?, ?, ?)
                """;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(upsertSql)) {
            ps.setString(1, order.getId());
            ps.setString(2, order.getCliente());
            ps.setBigDecimal(3, order.getImporte());
            ps.setString(4, order.getTipo().name());
            ps.setTimestamp(5, Timestamp.from(Instant.now()));
            ps.executeUpdate();
        }

        LOG.infof("Pedido persistido en H2: %s", order);
    }
}
