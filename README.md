# 선착순 쿠폰 발급 시스템

Spring API가 Redis에서 선착순 몫을 배정하고, 워커가 Kafka를 거쳐 MySQL에 발급한다. 발급 API의 `202`를 받은 사용자는 앱을 종료해도 된다. 재전송과 장애 복구는 원래 배정 번호로 서버가 수행한다. 쿠폰 사용은 Kafka의 원본 접수 시각으로 만료 여부를 판정하고 최종 할인액을 MySQL에 기록한다.

```mermaid
flowchart LR
    Client["사용자"] --> API["Spring API"]
    API -->|"① 발급 신청"| Redis["Redis · 선착순 배정과 전달 기록"]
    Redis -->|"디스크에 배정 확인"| API
    Redis -->|"배정 작업 읽기"| Relay
    subgraph Worker["Spring 워커 컨테이너"]
      Relay["전달 작업자"]
      Consumer["발급·사용 컨슈머"]
    end
    Relay -->|"배정 번호로 전송"| Kafka["Kafka"]
    API -->|"② 사용 요청 접수"| Kafka
    Kafka -->|"접수 확인"| API
    Kafka -->|"컨슈머가 읽음"| Consumer
    Consumer -->|"발급 또는 할인 결과 확정"| MySQL["MySQL"]
    API -->|"내 쿠폰과 사용 결과 조회"| MySQL
```

## 단계별 과제와 시연 범위

현재 실행 구성은 Stage 3의 Redis 배정과 Kafka 컨슈머 저장을 구현한다. Stage 1의 MySQL 단독 발급과 Stage 2의 Kafka 없는 발급은 별도 실행 경로가 없다. 발급·사용 요청은 아래 예시처럼 `X-User-Id` 헤더를 보내며, 202를 받은 뒤 상태 조회에서 최종 결과를 확인한다. 제공 k6 예시는 본문의 `userId`로 신청하고 발급 성공을 200으로 집계하므로 현재 API와 차이가 있다. [여섯 API와 단계별 명세 대조](docs/STAGE-REVIEW.md)

## 실행

Docker Compose로 API·워커·MySQL 8.0·Redis 7.4·Kafka KRaft를 실행한다. API와 워커는 같은 Java 17 코드를 서로 다른 Spring 프로필로 기동한다.

```sh
docker-compose up -d
docker compose ps
curl -s http://localhost:8080/api/coupons/available
```

첫 실행은 이미지와 Gradle 의존성을 내려받는다. Compose 플러그인만 설치한 환경에서는 `docker compose up -d`로 실행하고, 소스를 변경한 뒤에는 `docker compose up -d --build`로 이미지를 갱신한다. 빈 MySQL 볼륨에서 20% 할인 행사 한 건(100장·발급 후 7일)을 만든다. 재고 준비 워커가 처리한 뒤 목록에 나타난다. MySQL은 UTC로 시각을 저장하며, 한국 시간으로 행사를 입력할 때는 UTC로 환산한다. 인프라 기본 포트는 MySQL 3306, Redis 6379, Kafka 9092다. API는 8080이다. 모두 로컬 인터페이스에 바인딩한다. 기존 서비스와 충돌하면 `MYSQL_PORT`, `REDIS_PORT`, `KAFKA_PORT`, `API_PORT`를 바꿀 수 있다. 로컬 도구는 호스트 공개 포트를, 컨테이너는 내부 서비스 이름을 사용한다.

```sh
docker compose stop worker
docker compose start worker
docker compose down
```

`down` 후 다시 기동하면 같은 프로젝트의 데이터 볼륨을 사용한다. 예시 행사를 다시 생성하거나 재고를 되돌리지 않는다.

## 요청 예시

로컬 과제에서 요청 사용자는 양의 정수 `X-User-Id`로 전달한다. 헤더는 실제 로그인 인증을 대체하는 과제용 입력이다. 공통 응답 필드는 `success`, `data`, `message`다.

```sh
curl -i -X POST -H 'X-User-Id: 7' http://localhost:8080/api/coupons/1/issue
curl -s -H 'X-User-Id: 7' http://localhost:8080/api/coupons/1/issue-status
curl -s -H 'X-User-Id: 7' http://localhost:8080/api/coupons/users/7
```

발급이 처리 중이면 잠시 뒤 상태 조회를 다시 호출한다. 보유 목록에 표시된 `issuedCouponId`를 아래 사용 URL에 넣는다. 아래 예시는 그 값이 1인 경우다. 같은 행사에 사용자 7이 다시 발급을 신청하면 409가 반환된다.

```sh
curl -i -X POST -H 'X-User-Id: 7' -H 'Content-Type: application/json' \
  -d '{"requestId":"U17","orderId":9001,"orderAmount":20000}' \
  http://localhost:8080/api/coupons/1/use
curl -s -H 'X-User-Id: 7' http://localhost:8080/api/coupons/use-requests/U17
```

| API | 결과 |
| --- | --- |
| `GET /api/coupons/available` | 기간 내 활성 행사 중 Redis에 재고가 있는 목록 |
| `GET /api/coupons/{couponId}/stock` | Redis 기준 잔여 수량 |
| `POST /api/coupons/{couponId}/issue` | 신규 배정은 202와 배정 번호, 중복·품절은 각각 409, 기간 밖은 400, 없는 쿠폰은 404 |
| `GET /api/coupons/{couponId}/issue-status` | 해당 사용자 기준 NOT_APPLIED, PROCESSING, ISSUED |
| `GET /api/coupons/users/{userId}` | 본인에게 실제 발급된 쿠폰과 상태 |
| `GET /api/coupons/users/{userId}/usable` | 본인의 미사용·유효 기간 내 쿠폰 |
| `POST /api/coupons/{issuedCouponId}/use` | Kafka 확인 후 202, 접수 응답 유실 시 최초 요청 번호와 본문으로 재전송 |
| `GET /api/coupons/use-requests/{requestId}` | 원래 주문 금액, 처리 상태, 성공 시 할인액·사용 시각, 거절 시 사유 |

사용 결과가 아직 MySQL에서 확인되지 않으면 UNKNOWN이다. 이미 202를 받은 호출자는 결과를 기다릴 수 있다. 같은 요청 번호로 금액을 바꾸면 원래 요청의 금액과 결과가 유지된다. MySQL 조회 자체가 불가능하면 503이다.

## 워커가 기록을 넘기는 순서

1. 재고 준비 작업이 새 행사를 발견해 Redis에 수량과 신청 기간을 준비한다. 발급 Lua 스크립트가 Redis 시각, 중복, 남은 수량을 검사하고 배정 번호·수량·Stream을 함께 기록한다. 로컬 AOF 동기화 확인 후 202를 반환한다.
2. 전달 워커가 Redis Stream을 읽고 Kafka 저장 확인 후에만 Redis에 완료 표시한다. 중간에 종료된 경우 미확인 항목을 같은 배정 번호로 인수한다.
3. 발급 컨슈머 2개가 2개 파티션을 나누어 처리한다. 이미 같은 배정이면 기존 발급을 확인한다. 새 발급이면 보유 쿠폰과 수량 증가를 한 DB 트랜잭션에서 확정한다.
4. 사용 컨슈머는 사용자와 요청 번호별로 원래 입력과 Kafka 시각을 먼저 등록한다. 보유 쿠폰 행을 NOWAIT로 잠그고, 성공 시 상태 변경·이력·할인 결과를 함께 확정한다.
5. 개별 기술 오류는 처음 포함 3회 시도 후 DLT로 넘긴다. DLT의 원문을 MySQL 복구 목록에 보존하고 1·5·15분 간격으로 재시도한다. DB 전체가 중단된 동안에는 같은 위치에서 재시도한다. 정리 작업은 DB 인계가 연속으로 확인되고 필수 컨슈머도 통과한 범위만 Kafka에서 지운다.

운영자 확인 대상은 `recovery_job.state='MANUAL'`이다. 원인 수정 뒤 아래 SQL을 실행하면 워커가 같은 원문과 ID로 처리한다. `123`은 복구 작업의 예시 번호다.

```sql
UPDATE recovery_job SET state='WAITING', attempts=0, next_attempt=UTC_TIMESTAMP(3)
WHERE id=123 AND state='MANUAL';
```

## 검증

```sh
./gradlew test
export COMPOSE_PROJECT_NAME=coupon-it-local API_PORT=48081 MYSQL_PORT=43307 REDIS_PORT=46380 KAFKA_PORT=49093
docker compose up -d --build
python3 scripts/verify.py
docker compose down
```

통합 시험은 새 행사를 만들고 해당 시험 프로젝트의 워커·Redis·MySQL을 중지하거나 재시작한다. `coupon-it-*` 프로젝트와 별도 포트·볼륨에서 실행한다. 특정 시나리오는 `python3 scripts/verify.py concurrency redis`처럼 선택한다. 두 동시성 시험은 실제 HTTP 응답의 사용자·배정 번호를 Redis와 MySQL의 집합과 대조한다. 장애 시험은 Redis에만 남긴 20건의 복구, Kafka 전달 중 응답 유실, DB 중단 중 접수, DLT 복구와 로그 정리를 포함한다.

[과제 원문](docs/ASSIGNMENT.md) · [설계와 선택 근거](docs/DESIGN.md) · [구현 계약](docs/IMPLEMENTATION.md) · [실행 결과](docs/DEVELOPMENT.md)
