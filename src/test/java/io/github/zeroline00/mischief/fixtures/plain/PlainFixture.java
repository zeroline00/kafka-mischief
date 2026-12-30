package io.github.zeroline00.mischief.fixtures.plain;

import io.github.zeroline00.mischief.Fault;
import io.github.zeroline00.mischief.Mischief;
import io.github.zeroline00.mischief.MischiefTest;
import org.junit.jupiter.api.BeforeEach;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = PlainShop.class)
@EmbeddedKafka(topics = "orders", partitions = 1, brokerProperties = "group.initial.rebalance.delay.ms=0")
public class PlainFixture {

    @Autowired
    KafkaTemplate<Object, Object> kafka;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void emptyShop() {
        jdbc.execute("drop all objects");
        jdbc.execute("create table stock(quantity int)");
        jdbc.execute("create table seen(id varchar)");
        jdbc.execute("insert into stock values (10)");
    }

    @MischiefTest(listener = "orders", faults = Fault.REBALANCE_OVERLAP)
    void stallAtTheDefaultPoint(Mischief mischief) {
        orderOnce(mischief);
    }

    @MischiefTest(listener = "orders", faults = Fault.REBALANCE_OVERLAP, stallBeforeListener = true)
    void stallBeforeTheListener(Mischief mischief) {
        orderOnce(mischief);
    }

    void orderOnce(Mischief mischief) {
        kafka.send("orders", "order-1");
        mischief.awaitSettled();
        assertThat(jdbc.queryForObject("select quantity from stock", Integer.class)).isEqualTo(9);
    }
}
