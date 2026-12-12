# 같은 파티션에서 다른 행사 신청자는 얼마나 기다리는가

행사 A와 B는 같은 Kafka 파티션을 사용한다. A의 발급 트랜잭션만 행사 행 잠금을 기다리게 하고, 그 뒤에 접수된 B가 언제 결과를 확인할 수 있는지 측정한다. B에게는 재고가 충분하고 B의 행사 행은 열려 있다. 세 워커 모두 동일한 MySQL 발급 트랜잭션과 마감 캐시를 사용한다.

## 측정 결과

A의 잠금이 풀리기 전에 B의 `ISSUED`를 확인한 횟수는 Spring 0/30회, Ring 30/30회, Parallel Consumer 30/30회였다. 아래는 B가 202를 받은 뒤 첫 결과 조회 성공까지 걸린 시간이다. 조건별 30건, p50은 중앙값, p95는 정렬한 30개 중 29번째 값이다. [API 원시 측정 180건](2026-12-12-api.csv) · [집계 코드](summarize.py)

| 워커 | 무경합 p50 / p95 | A 잠금 1초 p50 / p95 |
| --- | --- | --- |
| Spring `asyncAcks` | 29.6 / 39.7ms | 1,034.2 / 1,081.1ms |
| 직접 구현한 Ring Buffer | 16.2 / 18.2ms | 16.1 / 21.1ms |
| Parallel Consumer `KEY` | 17.0 / 22.6ms | 16.6 / 19.5ms |

Spring 대비 Ring의 경합 조건 중앙값 차이는 약 1.018초다. 이 차이는 다른 행사의 1초 잠금을 기다리지 않고 결과를 확정할 수 있었던 시간이다. Parallel Consumer도 같은 효과를 보였다. Ring과 Parallel Consumer의 중앙값 차이 0.5ms는 조회 간격(10ms)보다 작아 두 구현의 우열을 판정할 수 없다.

**현재 화면에서의 체감.** 화면과 같은 조회 간격으로 추가 측정한 60건은 전부 첫 조회에서 미확정, 두 번째 조회에서 발급 결과를 받았다. 경합 조건의 중앙값은 Spring 1,512.5ms, Ring 1,511.0ms, Parallel Consumer 1,511.1ms였다(각 10건). 세 경우 모두 1.5초 뒤 재조회가 결과 표시 시점을 정했다. 따라서 이 조건에서 보고할 수 있는 개선은 B의 결과 API가 확정 응답을 줄 수 있는 시점이다. 현재 화면에서 사용자 대기가 1초 줄었다는 근거는 없다. [화면 조회 간격 원시 측정 60건](2026-12-12-page.csv) · [화면의 폴링 간격](../../../src/main/resources/static/issue.js)

**기술 선택.** 직접 구현 과정에서 행사별 순서, 미완료 위치를 건너뛰지 않는 커밋, 파티션당 최대 4건까지의 재처리 범위를 설계하고 장애 조건에서 검증했다. 이번 비교로 키별 병렬 실행만을 위해 직접 구현할 필요는 없다는 점도 확인했다. Confluent는 원본 프로젝트의 유지보수 종료를 공지하고 원 개발자의 포크를 안내한다. 이 프로젝트는 장애 복구까지 검증한 Ring 워커를 기본으로 유지한다. 운영 의존성을 바꾸려면 유지보수되는 후보에서 재처리 범위와 MySQL 발급 보장도 검증해야 한다. 기존 장애 실험 40회·6회는 기본 워커의 결과다. [Confluent의 유지보수 공지](https://github.com/confluentinc/parallel-consumer#confluent-parallel-consumer)

## 왜 Parallel Consumer를 비교했나

초기 설계는 프로젝트가 쓰는 Spring Kafka의 `asyncAcks`와 직접 구현한 Ring Buffer만 비교했다. 이후 같은 문제를 해결하는 Confluent Parallel Consumer를 확인해 비교군에 추가했다. 이 라이브러리는 Kafka Java 컨슈머를 감싸 작업 배분, 실패 재시도, 오프셋 커밋을 관리한다. `KEY` 모드는 같은 키를 Kafka 기록 순으로 하나씩 실행하고 서로 다른 키를 병렬 실행한다. 행사 ID를 키로 쓰는 이 서비스에서 직접 구현을 대체할 수 있는 후보다. [공식 프로젝트](https://github.com/confluentinc/parallel-consumer) · [0.5.3.3 옵션 정의](https://github.com/confluentinc/parallel-consumer/blob/0.5.3.3/parallel-consumer-core/src/main/java/io/confluent/parallelconsumer/ParallelConsumerOptions.java)

| 방식 | A가 막힌 뒤 도착한 B를 처리하는 규칙 | 오프셋 관리 |
| --- | --- | --- |
| Spring Kafka `asyncAcks` | 애플리케이션의 행사별 큐를 사용한다. 같은 리스너에서 앞 poll 묶음의 승인이 끝나면 다음 묶음을 전달한다. | Spring이 순서가 바뀐 승인을 모아 커밋한다. |
| 직접 구현한 Ring Buffer | 행사별 큐를 사용한다. 파티션의 빈칸이 다음 poll 상한 이상이면 계속 읽는다. | 파티션당 미커밋 4건을 추적한다. 앞에서 연속으로 끝난 칸만 커밋하고 브로커 확인 뒤 칸을 재사용한다. |
| Confluent Parallel Consumer `KEY` | 라이브러리가 키별 순서를 지키며 독립된 키를 실행한다. | 커밋 위치와 함께 완료·미완료 범위를 Kafka 오프셋 메타데이터로 표현해 재시작 때 활용한다. 동시 실행 한도와 내부 버퍼의 크기는 각각 설정한다. |

`maxConcurrency=4`는 동시에 수행하는 작업 수다. Ring의 파티션당 미커밋 4칸과 의미가 다르다. 세 방식 모두 MySQL 커밋과 Kafka 커밋 사이에 재전달될 수 있으므로 발급 트랜잭션은 기존 접수 결과를 다시 사용할 수 있어야 한다. [Parallel Consumer의 오프셋 인코딩](https://github.com/confluentinc/parallel-consumer/tree/0.5.3.3#readme) · [같은 접수의 DB 판정](../../../src/main/java/coupon/service/IssueDecisionService.java)

## 잠금과 측정 구간

신규 발급만 정상적으로 흐를 때는 소비자가 같은 행사를 한 건씩 처리한다. 이 실험에서는 실제로 다른 트랜잭션이 같은 행사 행을 잡는 **구버전 배정 복구와 신규 신청의 중첩**을 사용했다. Redis Stream에 이전 형식의 배정 한 건을 넣으면 릴레이가 Kafka로 보내고, 구버전 처리기가 MySQL에서 행사 A 행을 잠근 뒤 보유 쿠폰을 삽입한다. 이때 신규 발급 처리기도 같은 행을 잠가야 한다. 전환 절차에서는 구버전 배정을 모두 소진한 뒤 신규 접수를 연다. 이 경합은 미처 소진하지 못한 배정이나 뒤늦게 재개된 복구 작업이 신규 접수와 겹칠 때 발생할 수 있다. [이전 배정 처리](../../../src/main/java/coupon/service/CouponFulfillmentService.java) · [행 잠금 SQL](../../../src/main/java/coupon/repository/CampaignRepository.java)

- **경합 조건**에서는 시험용 MySQL 트리거가 구버전 배정의 보유 쿠폰 삽입 도중 이름 잠금을 기다리게 한다. 이 시점에 이미 잡은 A 행사 행 잠금은 실제 서비스 코드의 것이다. `performance_schema.data_lock_waits`에서 해당 DB 연결이 `coupon` 테이블의 다른 요청을 막고 있음을 확인한 뒤 B를 접수한다. B의 HTTP 202 이후 1초에 이름 잠금을 해제하도록 예약하고 실제 해제 확인 시각도 기록한다. 1초는 실험자가 정한 장애 강도다. 실제 서비스의 잠금 빈도와 지속 시간은 여기서 추정할 수 없다.
- **대조 조건**에서는 같은 두 행사에 A와 B를 같은 순서로 접수한다. 구버전 배정과 이름 잠금은 넣지 않는다.
- 같은 클라이언트의 단조 시계로 B의 POST 시작, 202 수신, 결과 API에서 처음 `200 ISSUED`를 받은 시각을 기록한다. 주 지표는 202 이후 결과 확인까지의 시간이다. DB 커밋을 외부에서 관측한 상한으로, 요청·응답 왕복과 조회 간격이 포함된다.
- 기본 실험은 즉시 첫 조회 후 결과가 없으면 10ms 뒤 다시 조회한다. 각 구성·조건은 10회씩 3개 블록에서 측정한다. 워커 실행 순서를 블록마다 돌리고 각 블록 안에서 무경합·경합 순서를 번갈아 배치한다. 새 JVM마다 조건별 예열 1회를 제외한다. 별도 실험은 현재 웹 화면과 같은 간격으로 결과 API를 호출한다. 즉시 첫 조회가 미확정이면 1.5초 뒤 다시 조회한다. 화면 페인팅 시간은 포함하지 않는다.
- 각 쌍의 사용자·발급 번호·Kafka 기록 순서·파티션을 DB와 대조하고, 블록 마지막에 실제 그룹 커밋 위치, 실험 끝에 보유 쿠폰 행 수와 행사 발급 수량을 확인한다.

## 구성과 재현

로컬 단일 브로커 Kafka 4.1.2, MySQL 8.0, Spring Kafka 3.3.16, Kafka Java 클라이언트 3.9.2, Parallel Consumer 0.5.3.3을 사용했다. 세 방식의 poll 상한은 2건이다. Spring과 Ring은 파티션 2개에 읽기 스레드 2개와 공용 처리 스레드 4개를 둔다. 실험용 Parallel Consumer는 컨슈머 하나와 `KEY`, 동시 실행 4, 100ms 주기의 동기 커밋을 사용한다. 측정 입력은 매번 같은 파티션의 서로 다른 두 키다. 실험 이미지에서만 라이브러리를 추가하고 기본 워커는 Ring을 사용한다. [비교 워커 소스](ParallelConsumerLab.java) · [실험 스크립트](measure_wait.py)

저장소 루트에서 전용 Compose 프로젝트로 실행한다. 두 측정을 연속 실행할 때는 중간에 기본 Ring 워커로 복귀시킨다. 결과 파일은 새 경로를 지정한다.

```sh
export COMPOSE_PROJECT_NAME=coupon-it-wait1212 API_PORT=49511 MYSQL_PORT=49512 REDIS_PORT=49513 KAFKA_PORT=49514
docker compose up -d --build
lab=docs/experiments/issue-latency
docker build --build-context project=. -t coupon-it-wait1212-parallel "$lab"
python3 "$lab/measure_wait.py" --parallel-image coupon-it-wait1212-parallel --output /tmp/coupon-wait.csv
docker compose up -d --no-build --no-deps --force-recreate worker
python3 "$lab/measure_wait.py" --parallel-image coupon-it-wait1212-parallel --page-cadence --output /tmp/coupon-page-wait.csv
python3 "$lab/summarize.py" /tmp/coupon-wait.csv /tmp/coupon-page-wait.csv
docker compose down -v
```
