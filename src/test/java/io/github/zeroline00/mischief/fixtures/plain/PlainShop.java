package io.github.zeroline00.mischief.fixtures.plain;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;

/** Checks before acting and never opens a transaction, although one could be opened. */
@SpringBootApplication
public class PlainShop {

    private final JdbcTemplate jdbc;

    public PlainShop(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @KafkaListener(id = "orders", topics = "orders")
    void onOrder(String orderId) {
        if (jdbc.queryForObject("select count(*) from seen where id = ?", Integer.class, orderId) > 0) {
            return;
        }
        jdbc.update("update stock set quantity = quantity - 1");
        jdbc.update("insert into seen values (?)", orderId);
    }
}
