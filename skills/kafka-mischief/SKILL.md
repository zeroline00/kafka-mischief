---
name: kafka-mischief
description: Use when writing, reviewing or testing a Spring @KafkaListener that changes data, to check it survives a crash before the offset commit and a rebalance that makes two consumers process the same record.
---

# kafka-mischief

Add a test that puts the real listener under both faults.

1. Check the project uses Spring Boot 4.1+ with `spring-kafka`, and has `spring-kafka-test`.
   Check `io.github.zeroline00:kafka-mischief` is a test dependency. If not, ask the user before
   adding it.
2. The listener needs an `id` and `topics`. Batch listeners and Kafka transactions are not supported.
3. Write a `@SpringBootTest` with `@EmbeddedKafka` and
   `spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}`.
4. In `@BeforeEach`, reset the data the listener changes.
5. Write one `@MischiefTest(listener = "<id>")` method with a `Mischief` parameter: send inside the
   method, call `mischief.awaitSettled()`, then assert the final state that must hold however often
   the record was delivered.
6. Run it. A failure names the fault and the record.

Rules:
- Do not weaken the assertion to make a fault pass. Report the failure and suggest a fix, usually a
  unique key inserted in the same transaction as the change.
- Never point the test at a real broker.
- If `REBALANCE_OVERLAP never happened` and the listener opens no transaction, set
  `stallBeforeListener = true` and tell the user what that no longer covers.
