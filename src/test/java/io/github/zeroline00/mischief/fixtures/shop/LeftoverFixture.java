package io.github.zeroline00.mischief.fixtures.shop;

import org.junit.jupiter.api.BeforeEach;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

/** Leaves a record behind that no listener has processed, as a failed earlier test would. */
public class LeftoverFixture extends OrderFixture {

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @BeforeEach
    void leaveARecordBehind() throws Exception {
        registry.getListenerContainer("orders").stop();
        kafka.send("orders", "left-over").get();
    }
}
