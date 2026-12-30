package io.github.zeroline00.mischief.fixtures.shop;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.transaction.annotation.Transactional;

/** A tiny application: each order event takes one item out of stock. */
@SpringBootApplication
public class Shop {

    public enum Guard { NONE, CHECK_THEN_ACT, UNIQUE_KEY }

    public static volatile Guard guard = Guard.NONE;

    private final JdbcTemplate jdbc;

    public Shop(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    @KafkaListener(id = "orders", topics = "orders")
    void onOrder(String orderId) {
        if (guard == Guard.CHECK_THEN_ACT) {
            if (jdbc.queryForObject("select count(*) from seen where id = ?", Integer.class, orderId) > 0) {
                return;
            }
            jdbc.update("insert into seen values (?)", orderId);
        }
        if (guard == Guard.UNIQUE_KEY) {
            try {
                jdbc.update("insert into seen_unique values (?)", orderId);
            }
            catch (DuplicateKeyException ex) {
                return;
            }
        }
        jdbc.update("update stock set quantity = quantity - 1");
    }
}
