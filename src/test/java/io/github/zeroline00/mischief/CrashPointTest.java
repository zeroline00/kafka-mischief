package io.github.zeroline00.mischief;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CrashPointTest {

    private static final TopicPartition ORDERS = new TopicPartition("orders", 0);

    @Test
    void aCommitMadeBeforeAnyRecordIsNotTheOneThatIsLost() {
        var broker = new MockConsumer<Object, Object>("earliest");
        broker.assign(List.of(ORDERS));
        broker.updateBeginningOffsets(Map.of(ORDERS, 0L));
        var crash = new CrashBeforeCommit(() -> { });
        var consumer = crash.wrap(broker);

        consumer.commitSync(Map.of(ORDERS, new OffsetAndMetadata(0)));   // on assignment
        assertThat(crash.fired()).isFalse();
        assertThat(broker.committed(java.util.Set.of(ORDERS)).get(ORDERS).offset()).isZero();

        broker.addRecord(new ConsumerRecord<>("orders", 0, 0, "A-17", "order"));
        consumer.poll(java.time.Duration.ZERO);
        consumer.commitSync(Map.of(ORDERS, new OffsetAndMetadata(1)));   // after the work
        assertThat(crash.fired()).isTrue();
        assertThat(crash.affected()).isEqualTo("orders-0@0 key=A-17");
        assertThat(broker.committed(java.util.Set.of(ORDERS)).get(ORDERS).offset()).isZero();
    }
}
