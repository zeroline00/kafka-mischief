# Contributing

Issues and pull requests are welcome, in English or Korean.

```bash
./gradlew test                        # JDK 21
./gradlew test -PbootVersion=4.1.4    # the older supported Spring Boot
```

- Tests run real listeners on an embedded broker, driven through the JUnit test kit. The fixtures
  are in `src/test/java/**/fixtures`. Add a test for any change in behavior.
- A fault is only accepted if it reproduces every time. No flaky tests.
- Out of scope for now: batch listeners, Kafka transactions, the new consumer group protocol,
  network faults, duplicate and reordering schedules. Please open an issue before working on these.

## Releases

Start commit messages with `feat:` or `fix:` (add `!` for a breaking change). release-please keeps a release pull request up to date; merging it publishes the release.
