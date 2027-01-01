package io.github.zeroline00.mischief.fixtures.shop;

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

@SpringBootTest(classes = Shop.class)
@EmbeddedKafka(topics = "orders", partitions = 1, brokerProperties = "group.initial.rebalance.delay.ms=0")
public class OrderFixture {

    @Autowired
    KafkaTemplate<Object, Object> kafka;

    @Autowired
    JdbcTemplate jdbc;

    @BeforeEach
    void emptyShop() {
        jdbc.execute("drop all objects");
        jdbc.execute("create table stock(quantity int)");
        jdbc.execute("create table seen(id varchar)");
        jdbc.execute("create table seen_unique(id varchar primary key)");
        jdbc.execute("insert into stock values (10)");
    }

    @MischiefTest(listener = "orders", faults = {})
    void baseline(Mischief mischief) {
        orderOnce(mischief);
        assertThat(mischief.fault()).isEqualTo(Fault.NONE);
    }

    @MischiefTest(listener = "orders", faults = Fault.CRASH_BEFORE_COMMIT)
    void crash(Mischief mischief) {
        orderOnce(mischief);
    }

    @MischiefTest(listener = "orders", faults = Fault.REBALANCE_OVERLAP)
    void overlap(Mischief mischief) {
        orderOnce(mischief);
    }

    @MischiefTest(listener = "orders", faults = Fault.CRASH_BEFORE_COMMIT)
    void forgetsToWait(Mischief mischief) {
        kafka.send("orders", "order-1");
    }

    @MischiefTest(listener = "orders", faults = Fault.CRASH_BEFORE_COMMIT)
    void sleepsInsteadOfWaiting(Mischief mischief) throws InterruptedException {
        kafka.send("orders", "order-1");
        Thread.sleep(3000);
    }

    void orderOnce(Mischief mischief) {
        kafka.send("orders", "order-1");
        mischief.awaitSettled();
        assertThat(jdbc.queryForObject("select quantity from stock", Integer.class)).isEqualTo(9);
    }
}
