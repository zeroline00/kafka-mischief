# kafka-mischief

**Does your Kafka listener still get it right when the consumer dies, or loses its partition halfway through?**

[한국어](README.ko.md)

Sending the same message twice is an easy test to write. It does not cover the two moments that
actually cause trouble:

- the consumer dies **after the database commit and before the offset commit**
- a rebalance hands the record to **a second consumer while the first one is still working on it**

`kafka-mischief` makes both happen to your real `@KafkaListener`, inside an ordinary
`@SpringBootTest` with `@EmbeddedKafka`. No Docker, no changes to the listener.

```java
@SpringBootTest
@EmbeddedKafka(topics = "orders")
class OrderListenerTest {

    @Autowired KafkaTemplate<Object, Object> kafka;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void resetData() { /* 10 items in stock, no processed orders */ }

    @MischiefTest(listener = "orders")          // the id of the @KafkaListener
    void stockDropsOnce(Mischief mischief) {
        kafka.send("orders", "order-1");
        mischief.awaitSettled();                // plays the fault out, waits for the offsets
        assertThat(jdbc.queryForObject("select quantity from stock", Integer.class)).isEqualTo(9);
    }
}
```

The method runs three times: without a fault, with `CRASH_BEFORE_COMMIT` and with
`REBALANCE_OVERLAP`. A failure says which fault hit which record:

```
[REBALANCE_OVERLAP on orders-0@1] expected: 9 but was: 8
```

## Why the overlap matters

A common guard is to check whether the order was seen, then act and remember it. It passes a
redelivery test. It fails here:

| Listener | Send twice | Crash before commit | Rebalance overlap |
| --- | --- | --- | --- |
| No guard | fails | fails | fails |
| `select`, then update and insert | passes | passes | **fails** |
| Insert under a unique key first | passes | passes | passes |

Both consumers run the `select` before either transaction has committed, so both take the item.

## Install

Not on Maven Central yet. Build it once into your local repository (JDK 21):

```bash
git clone https://github.com/zeroline00/kafka-mischief
cd kafka-mischief && ./gradlew publishToMavenLocal
```

<!-- x-release-please-start-version -->
```groovy
repositories { mavenLocal(); mavenCentral() }

dependencies {
    testImplementation 'io.github.zeroline00:kafka-mischief:0.1.0'
    testImplementation 'org.springframework.boot:spring-boot-starter-test'
    testImplementation 'org.springframework.kafka:spring-kafka-test'
}
```
<!-- x-release-please-end -->

Tested with Spring Boot 4.1 and 4.2 on Java 17 bytecode. Point the clients at the embedded broker:

```properties
spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}
```

Adding `brokerProperties = "group.initial.rebalance.delay.ms=0"` to `@EmbeddedKafka` makes the
tests start faster.

## How the faults work

- **`CRASH_BEFORE_COMMIT`** drops the first offset commit that follows a record and restarts the
  listener, which reads again from the last committed offset. It does not depend on timing.
- **`REBALANCE_OVERLAP`** stalls the consumer just before its database transaction commits, removes
  it from the group, and starts a second consumer with the same listener. If the second one has not
  finished after one second, it is assumed to be waiting for the first one's locks, and the first one
  is let go. Keep your database lock timeout longer than that.

If the listener opens no transaction, use `@MischiefTest(..., stallBeforeListener = true)` to stall
it before it is called instead. That only covers "a stale consumer processes late", not two
transactions at once.

A run whose fault never happened fails, so a test cannot pass by accident.

## Safety

The tool changes consumer group offsets and removes group members. It refuses to run unless the test
has an `@EmbeddedKafka` broker and every `ConsumerFactory` bean points at it. A factory that is not a
bean, or a `bootstrap.servers` set on the listener itself, is not checked.

## What it does not do

- **Tested with H2 only so far.** MySQL and PostgreSQL lock differently; support for them is
  planned for a later version.
- Only record listeners declared with `topics`. No batch listeners, topic patterns or
  `topicPartitions`.
- No Kafka transactions, no `enable.auto.commit=true`, classic consumer group protocol only.
- No network or broker faults. For those, look at Toxiproxy.
- No duplicate or reordering schedules.
  [redelivery-lab](https://github.com/KarthickRamesh17/redelivery-lab) does that.
- Records have to be sent inside the test method; anything sent earlier is skipped.
- Resetting your database between runs is up to you (`@BeforeEach`).
- Do not run these tests in parallel with others that use the same application context.

This project is not affiliated with Apache Kafka or the Apache Software Foundation.

[MIT](LICENSE)
