# 마지막 한 장을 처리하는 도중 Kafka 파티션을 인계하면

2026-12-12. 같은 행사에서 민지가 먼저 신청하고 준호가 뒤따른다. A가 민지를 처리하던 중 파티션을 반납할 때, B의 시작 위치와 MySQL에 남는 당첨자를 확인했다. 현재 즉시 반납 경로와 실험용 최대 100ms 대기를 비교했다. [측정 40회](2026-12-12.csv) · [실험 코드](HandoffProbe.java)

## 어떻게 인계 시점을 고정했나

1. 실제 Kafka에 단일 파티션 토픽을 만들고 같은 그룹의 컨슈머 A와 B를 한 JVM에 준비한다. 매회 재고 한 장짜리 새 행사를 만든다. A가 첫 신청을 받기 전 그룹의 커밋 위치가 민지의 오프셋인지 확인한다.
2. 발급 트랜잭션 안에서 생성된 발급 번호를 읽는다. 커밋 직전 조건은 Spring의 `beforeCommit`, 직후 조건은 `afterCommit`에서 A의 DB 스레드를 붙잡는다. 준호의 신청도 Kafka에 기록한다. A가 읽은 건 민지 한 건이며 준호는 아직 브로커에서 기다린다. 별도 DB 연결에서 당첨 행이 각각 0건·1건인지, 브로커에 저장된 그룹 위치가 민지인지 확인한다.
3. A가 `unsubscribe()`를 호출한다. 실제 Kafka 반납 콜백에서 즉시 반납하거나, 최대 100ms 동안 실행 중인 민지의 완료를 기다린다. 후자는 앞에서부터 완료한 위치를 남은 시간 안에 `commitSync`한다. A의 반납 후 B가 첫 poll을 호출한다. B의 할당 콜백에서 `position()`을 읽고 실제 DB 발급 함수에 들어온 횟수도 센다.
4. 짧은 작업은 A의 반납 콜백 시작 25ms 뒤에 멈춰 둔 스레드를 풀어 준다. 긴 작업은 B가 민지의 DB 함수에 들어올 때까지 A를 잡아 둔다. 커밋 전 조건에서는 MySQL의 `performance_schema.data_lock_waits`에 행사 행 잠금 대기까지 나타나야 A를 풀어 준다. 커밋 후에는 B가 잠금을 기다릴 필요가 없다.
5. 최종 접수 두 건의 사용자·상태·원본 오프셋, 민지의 최초 발급 번호, 보유 쿠폰 수와 행사 발급 수량, 최종 그룹 오프셋을 검사한다. 예열 한 회를 제외하고 각 조합을 5회씩 실행했다. 즉시 인계와 제한 대기의 실행 순서는 회차마다 바꿨다.

## 관측값

인계 시간은 A의 반납 콜백 진입부터 B의 파티션 할당 콜백 진입까지의 경과 시간이다. 한 JVM의 단조 시계로 쟀다. 표의 시간은 각 5회의 중앙값이고 재처리는 B가 민지의 발급 함수를 다시 실행한 횟수다.

| A를 멈춘 시점 | A 작업을 풀어 준 조건 | 즉시 인계 | 최대 100ms 대기 |
| --- | --- | --- | --- |
| DB 커밋 직전 | 반납 시작 25ms 후 | 5.87ms · 재처리 5/5회 | 43.19ms · 재처리 0/5회 |
| DB 커밋 직후 | 반납 시작 25ms 후 | 5.98ms · 재처리 5/5회 | 40.95ms · 재처리 0/5회 |
| DB 커밋 직전 | B의 행사 행 잠금 대기 관측 후 | 6.62ms · 재처리 5/5회 | 107.65ms · 재처리 5/5회 |
| DB 커밋 직후 | B가 민지를 다시 처리하기 시작한 후 | 6.52ms · 재처리 5/5회 | 117.04ms · 재처리 5/5회 |

40회 모두 민지의 원래 발급 번호가 유지됐고 행사 발급 수량과 보유 쿠폰 수는 1이었다. 준호의 결과는 `CLOSED`, 최종 그룹 위치는 준호 다음이었다. 커밋 직전부터 A와 B를 겹치게 한 10회 모두 B의 실제 DB 행 잠금 대기를 관측했다. 짧은 작업에서만 100ms 대기가 재처리 1건을 줄였다. 현재 기본값인 즉시 인계를 유지한다. 파티션당 네 개의 미커밋 칸으로 재전달 범위를 제한하고, DB에서 기존 접수 결과를 재사용한다.

이 시험은 정상 반납 경로와 실행 중인 DB 작업의 중첩을 다룬다. 두 컨슈머는 같은 JVM에서 서로 다른 배정 상태를 가지고 실제 Kafka 그룹에 참여했다. 인계 시간에는 B의 첫 그룹 가입이 포함된다. 프로세스 강제 종료·세션 만료·네트워크 단절과 여러 파티션을 동시에 반납하는 환경의 지연은 측정 범위 밖이다.

## 재현

저장소 루트에서 초기화된 전용 Compose 프로젝트를 사용한다. 아래 예시는 기본 로컬 실험 자격증명과 별도 호스트 포트를 쓴다. 실험 도구가 새로운 토픽·그룹·행사를 생성하며 로컬 이미지에만 계측을 적용한다. 두 조회 권한은 커밋 전 중첩 조건의 행 잠금 검증에 쓰인다.

```sh
export COMPOSE_PROJECT_NAME=coupon-it-handoff-1212
export MYSQL_PORT=49316 REDIS_PORT=49317 KAFKA_PORT=49318
docker compose up -d mysql kafka redis
sh docs/experiments/issue-handoff/build.sh
# MySQL 초기화가 끝난 후 실행
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -u root' <<'SQL'
GRANT SELECT ON performance_schema.data_lock_waits TO 'coupon'@'%';
GRANT SELECT ON performance_schema.data_locks TO 'coupon'@'%';
SQL
docker run --rm --network "${COMPOSE_PROJECT_NAME}_default" -e KAFKA_SERVERS=kafka:29092 \
  -e REDIS_HOST=redis -e 'DB_URL=jdbc:mysql://mysql:3306/coupon_db?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true' \
  coupon-it-handoff-1212-run > /tmp/coupon-handoff.log
awk '/^CSV / {print substr($0,5)} /^ROW / && $2 !~ /^0,/ {print substr($0,5)}' /tmp/coupon-handoff.log
docker compose down -v
```
