# kafka-mischief

**컨슈머가 죽거나 처리 도중 파티션을 빼앗겨도, 내 Kafka 리스너의 결과가 맞을까요?**

[English](README.md)

같은 메시지를 두 번 보내는 테스트는 쉽게 씁니다. 그런데 실제로 사고가 나는 두 순간은 빠집니다.

- **DB 커밋 뒤, 오프셋 커밋 전에** 컨슈머가 죽는다
- 첫 컨슈머가 **아직 처리 중일 때** 리밸런스로 두 번째 컨슈머가 같은 레코드를 받는다

`kafka-mischief`는 `@EmbeddedKafka`를 쓰는 보통의 `@SpringBootTest` 안에서, 실제
`@KafkaListener`에 이 두 상황을 일으킵니다. Docker도, 리스너 수정도 필요 없습니다.

```java
@SpringBootTest
@EmbeddedKafka(topics = "orders")
class OrderListenerTest {

    @Autowired KafkaTemplate<Object, Object> kafka;
    @Autowired JdbcTemplate jdbc;

    @BeforeEach
    void resetData() { /* 재고 10개, 처리한 주문 없음 */ }

    @MischiefTest(listener = "orders")          // @KafkaListener 의 id
    void 재고는_한_번만_줄어든다(Mischief mischief) {
        kafka.send("orders", "order-1");
        mischief.awaitSettled();                // 장애를 일으키고 오프셋 커밋까지 기다린다
        assertThat(jdbc.queryForObject("select quantity from stock", Integer.class)).isEqualTo(9);
    }
}
```

메서드는 세 번 실행됩니다: 장애 없이, `CRASH_BEFORE_COMMIT`, `REBALANCE_OVERLAP`. 실패하면 어떤
장애가 어느 레코드에서 일어났는지 알려 줍니다.

```
[REBALANCE_OVERLAP on orders-0@1] expected: 9 but was: 8
```

## 겹침을 따로 봐야 하는 이유

"처리한 주문인지 조회하고, 처리한 뒤 기록"하는 방식은 흔합니다. 재전달 테스트는 통과하지만 여기서는
실패합니다.

| 리스너 | 두 번 보내기 | 커밋 직전 종료 | 리밸런스 겹침 |
| --- | --- | --- | --- |
| 방지 없음 | 실패 | 실패 | 실패 |
| `select` 뒤 update·insert | 통과 | 통과 | **실패** |
| 유일 키에 먼저 insert | 통과 | 통과 | 통과 |

두 트랜잭션이 커밋되기 전에 둘 다 `select`를 지나가서, 둘 다 재고를 뺍니다.

## 설치

아직 Maven Central에 없습니다. 로컬 저장소에 한 번 빌드합니다(JDK 21).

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

Spring Boot 4.1·4.2에서 확인했고, 바이트코드는 Java 17입니다. 클라이언트가 내장 브로커를 보게 하세요.

```properties
spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}
```

`@EmbeddedKafka`에 `brokerProperties = "group.initial.rebalance.delay.ms=0"`을 넣으면 테스트가 빨리
시작합니다.

## 장애를 일으키는 방식

- **`CRASH_BEFORE_COMMIT`**: 레코드를 받은 뒤의 첫 오프셋 커밋을 버리고 리스너를 다시 띄웁니다. 마지막
  커밋 위치부터 다시 읽습니다. 타이밍에 기대지 않습니다.
- **`REBALANCE_OVERLAP`**: DB 트랜잭션 커밋 직전에 컨슈머를 붙잡고, 그룹에서 빼고, 같은 리스너를 가진
  두 번째 컨슈머를 띄웁니다. 두 번째가 1초 안에 끝나지 않으면 첫 번째의 잠금을 기다리는 것으로 보고
  첫 번째를 풀어 줍니다. DB 잠금 제한 시간은 이보다 길어야 합니다.

리스너가 트랜잭션을 열지 않으면 `stallBeforeListener = true`를 쓰세요. 리스너 호출 직전에 붙잡습니다.
이 경우는 "뒤처진 컨슈머가 늦게 처리하는 상황"만 확인하고, 두 트랜잭션이 동시에 도는 상황은 아닙니다.

장애가 실제로 일어나지 않은 실행은 실패합니다. 우연히 통과할 수 없습니다.

## 안전

이 도구는 컨슈머 그룹 오프셋을 바꾸고 그룹 멤버를 내보냅니다. `@EmbeddedKafka` 브로커가 있고 모든
`ConsumerFactory` 빈이 그 브로커를 가리킬 때만 실행합니다. 빈이 아닌 팩토리나 리스너에 직접 지정한
`bootstrap.servers` 는 검사하지 않습니다.

## 하지 않는 것

- **지금까지 H2에서만 확인했습니다.** MySQL과 PostgreSQL은 잠금 동작이 달라, 다음 버전에서 다룰
  예정입니다.
- `topics`로 선언한 레코드 리스너만 지원합니다. 배치 리스너, 토픽 패턴, `topicPartitions`는 안 됩니다.
- Kafka 트랜잭션과 `enable.auto.commit=true`는 안 되고, classic 그룹 프로토콜만 지원합니다.
- 네트워크·브로커 장애는 다루지 않습니다. Toxiproxy를 보세요.
- 중복·순서 뒤바뀜 일정은 만들지 않습니다.
  [redelivery-lab](https://github.com/KarthickRamesh17/redelivery-lab)이 그 일을 합니다.
- 레코드는 테스트 메서드 안에서 보내야 합니다. 그전에 보낸 것은 건너뜁니다.
- 실행 사이의 DB 초기화는 직접 해야 합니다(`@BeforeEach`).
- 같은 애플리케이션 컨텍스트를 쓰는 테스트와 병렬로 실행하지 마세요.

Apache Kafka, Apache Software Foundation과 무관한 프로젝트입니다.

[MIT](LICENSE)
