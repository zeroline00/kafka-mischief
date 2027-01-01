package io.github.zeroline00.mischief.fixtures.shop;

import io.github.zeroline00.mischief.Mischief;
import io.github.zeroline00.mischief.MischiefTest;
import org.junit.jupiter.api.BeforeEach;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;

/** Two listeners in one group, so the group's offsets cannot be changed while the other one runs. */
@Import(SharedGroupFixture.Neighbour.class)
@EmbeddedKafka(topics = "orders", partitions = 2,
        brokerProperties = "group.initial.rebalance.delay.ms=0")
public class SharedGroupFixture extends OrderFixture {

    public static volatile MessageListenerContainer underTest;

    @TestConfiguration
    static class Neighbour {

        @KafkaListener(id = "neighbour", groupId = "orders", topics = "orders")
        void onSameTopic(String value) {
        }
    }

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @BeforeEach
    void remember() {
        underTest = registry.getListenerContainer("orders");
        // the start only fails once both are members of the group
        ContainerTestUtils.waitForAssignment(underTest, 1);
        ContainerTestUtils.waitForAssignment(registry.getListenerContainer("neighbour"), 1);
    }

    @MischiefTest(listener = "orders", faults = {})
    void sharedGroup(Mischief mischief) {
    }
}
