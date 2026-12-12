# 구현된 구조와 API 계약

## 영희가 마지막 쿠폰 한 장을 받는 과정

영희가 행사 42에 신청하면 API는 행사 번호를 Kafka 키로, 사용자와 접수 번호를 본문으로 보낸다. Kafka가 기록하면 API는 202와 조회 주소를 반환한다. 워커가 꺼져 있어도 여기까지 진행할 수 있다. 브라우저는 같은 접수 번호로 결과를 주기적으로 조회한다. [접수 API](../src/main/java/coupon/controller/CouponCommandController.java) · [화면에서 결과 확인](../src/main/resources/static/issue.js)

워커는 행사 42의 신청을 같은 파티션의 오프셋 순서로 읽는다. Kafka 기록 시각이 행사 기간 안이고 잔여 수량이 있으면 MySQL에서 이전 발급을 확인한다. 영희의 첫 발급이면 보유 쿠폰, 행사 발급 수량, 접수 결과, Kafka 처리 위치를 함께 커밋한다. 재전송한 접수 번호는 기존 결과를 유지한다. 마지막 장이 커밋된 뒤 Redis에 마감을 표시한다. 이후 신규 방문자는 신청 응답에서 “마감된 행사입니다.”를 볼 수 있다. [발급 트랜잭션](../src/main/java/coupon/service/IssueDecisionService.java) · [신규 발급 컨슈머](../src/main/java/coupon/worker/RingIssueConsumer.java) · [마감 캐시](../src/main/java/coupon/infra/CampaignCache.java)

## 영희가 이 쿠폰을 주문에 사용하는 과정

앱은 주문 번호, 할인 전 금액, 처음 한 번 만든 사용 요청 번호를 보낸다. Spring은 Kafka가 사용 요청을 기록하면 202를 반환한다. 워커가 나중에 읽더라도 최초 Kafka 기록 시각을 기준으로 사용 기한을 판정한다. 워커는 해당 보유 쿠폰 행을 잠그고 사용 조건을 확인한다. 사용 성공 시 MySQL이 쿠폰 상태, 할인 결과, 주문별 사용 이력을 함께 확정한다. 다른 주문이 같은 쿠폰의 잠금을 이미 잡고 있으면 뒤의 요청은 즉시 COUPON_BUSY가 된다. [사용 요청](../src/main/java/coupon/controller/CouponCommandController.java) · [상태 조회](../src/main/java/coupon/controller/CouponQueryController.java) · [테이블과 유일성 제약](../infra/mysql/001-schema.sql)

같은 사용자가 같은 요청 번호로 재전송하면 처음 접수한 주문·금액·접수 시각·결과가 유지된다. 같은 번호에 다른 금액을 담아 보내도 할인은 다시 적용되지 않는다. 조회 시 반환된 원래 금액으로 어느 제출이 유효했는지 확인할 수 있다. 새로운 주문 또는 금액의 요청에는 새 요청 번호가 필요하다.

## API에서 상태를 읽는 곳

| 궁금한 점 | 요청 | 읽는 기록과 응답 |
| --- | --- | --- |
| 지금 신청할 자리가 있는가 | 발급 가능 목록·잔여 수량 | 목록은 MySQL의 기간·상태·잔여 수량을 함께 조회한다. 수량 단건 조회는 Redis의 화면용 캐시를 먼저 본다. |
| 특정 행사에서 내 몫이 확보됐는가 | 발급 상태 조회 | 접수 번호로 MySQL의 확정 결과를 읽는다. ISSUED면 발급 번호가 있다. 결과가 아직 없으면 HTTP 202와 UNCONFIRMED다. |
| 사용할 쿠폰이 생겼는가 | 내 쿠폰·사용 가능 목록 | MySQL에서 발급이 확정된 보유 쿠폰을 읽는다. 유효 기한은 여기서 조회 시각과 비교한다. |
| 주문에 할인이 적용됐는가 | 사용 결과 조회 | MySQL에서 PROCESSING·USED·REJECTED와 금액 또는 거절 사유를 읽는다. DB에 아직 보이지 않으면 UNKNOWN, DB 조회가 불가능하면 HTTP 503이다. |

과제에서 정하지 않은 세부 계약은 양의 정수 사용자 헤더 `X-User-Id`, 사용 본문의 `requestId`·`orderId`·`orderAmount`, 사용 결과 경로 `GET /api/coupons/use-requests/{requestId}`로 정했다. 요청 번호는 영문 대소문자·숫자·밑줄·하이픈을 허용하는 1~64자다. 사용자를 구분하는 헤더는 로컬 실습용이다. 주문 생성과 결제는 외부 호출자가 맡으며 이 프로젝트는 쿠폰 할인을 판정한다. [전체 API와 실행 예시](../README.md#요청-예시)

## 코드 구조

| 위치 | 책임 |
| --- | --- |
| [컨트롤러](../src/main/java/coupon/controller) | HTTP 입력, 응답 DTO, 오류의 HTTP 상태 변환 |
| [서비스](../src/main/java/coupon/service) | 발급·사용·조회 흐름, 트랜잭션, 재시도와 복구 결정 |
| [모델](../src/main/java/coupon/model) · [저장소](../src/main/java/coupon/repository) | 쿠폰 할인 규칙, 요청과 조회 결과 타입, MySQL 조회·갱신·잠금 |
| [인프라](../src/main/java/coupon/infra) · [워커](../src/main/java/coupon/worker) | Redis와 Kafka 연결 및 명령 실행, Kafka 수신과 정기 작업 진입점 |

`IssueDecisionService`는 신규 발급 결과를, `CouponFulfillmentService`는 기존 배정 또는 사용 결과를 각각 Kafka 처리 위치와 같은 트랜잭션에서 기록한다. 사용 컨슈머는 결과 확정 전에 최초 요청과 접수 시각을 먼저 커밋한다. `CouponRecoveryService`는 실패 원문 보존과 인계 위치 기록을 함께 커밋하고, 재처리할 때는 확정 결과와 복구 작업의 완료 상태를 함께 커밋한다. [확정 트랜잭션](../src/main/java/coupon/service/CouponFulfillmentService.java) · [복구 트랜잭션](../src/main/java/coupon/service/CouponRecoveryService.java)

## 장애를 조사할 때 따라갈 기록

| 마지막으로 확인한 기록 | 다음 담당과 동작 |
| --- | --- |
| 이전 버전 Redis에 배정 번호와 Stream 항목이 있다 | 전달 워커가 Kafka 전송을 확인한다. Kafka에 이미 도착했을 가능성이 있어도 같은 배정 번호로 재전송한다. |
| Kafka에는 원본이 있고 MySQL에 아직 결과가 없다 | 컨슈머가 읽어 DB에 저장한다. DB 전체가 중단됐다면 원본 위치를 유지하고 복구를 기다린다. |
| 신규 발급 신청 하나의 DB 기록이 반복 실패한다 | 실패한 신청을 같은 행사 대기열의 맨 앞에 두고 2초 후 재시도한다. 같은 파티션의 다른 행사는 미커밋 한도 안에서 처리할 수 있다. Kafka 재시작 위치는 실패한 신청 앞까지 진행한다. |
| 쿠폰 사용 또는 이전 버전 배정 한 건이 반복해서 실패한다 | 최초 포함 3회 후 실패 전용 토픽(DLT)에 보낸다. 복구 워커가 원문을 MySQL에 보존하고 1분·5분·15분 후 다시 처리한다. 이후 MANUAL이 되면 원인 수정 후 같은 작업을 재개한다. |
| MySQL에 결과 또는 원본을 가진 복구 작업이 있다 | 워커가 해당 Kafka 위치의 인계를 기록한다. 같은 파티션의 앞선 위치도 모두 인계됐고 담당 컨슈머가 통과했으면 그 구간을 정리한다. 구간의 끝은 MySQL에도 보존해 브로커 재시작 뒤 오래된 기록이 다시 보여도 정리를 이어간다. |

[컨슈머 재시도](../src/main/java/coupon/service/CouponProcessingService.java) · [복구 작업](../src/main/java/coupon/service/CouponRecoveryService.java) · [Kafka 정리](../src/main/java/coupon/service/KafkaLogCleanupService.java) · [실제 장애 시험 결과](DEVELOPMENT.md#결과)

## 마감 후 Redis 쓰기가 901회 발생한 이유

100장 행사에 서로 다른 사용자 1,000명의 접수를 Kafka에 쌓은 뒤 워커를 시작했다. MySQL 결과는 Kafka 오프셋 기준 앞 100명이 발급, 뒤 900명이 마감이었다. 첫 구현에서 워커는 마감 상태를 볼 때마다 Redis에 만료 시간과 값을 다시 썼다. Redis 7.4의 증분 AOF에서 해당 행사의 정확한 마감 키를 찾아 명령을 세니 마지막 장을 발급한 1회와 뒤 신청 900회를 합쳐 `SET`이 901건이었다. 같은 조건의 두 행사에서 같은 수가 나왔다.

행사 수량을 고정하고 추가 물량은 새 행사로 연다는 계약을 이용했다. 워커는 커밋 후 `SET coupon:closed:{id} SOLD_OUT NX EX 86400`을 시도한다. 처음만 키가 생성되고, 뒤 신청들이 이미 있는 키를 발견하면 값과 만료 시각을 유지한다. 키가 유실되면 다음 마감 판정에서 다시 만들 수 있다. 같은 조건의 다음 행사에서 AOF에 남은 마감 키 쓰기는 **1건**이었고 당첨자와 마감 건수는 같았다. 이 수치는 한 행사 키의 AOF 명령 수다. 워커의 Redis 호출 수나 디스크 동기화 횟수는 별개다. [마감 캐시 코드](../src/main/java/coupon/infra/CampaignCache.java) · [동시 신청 재현](../scripts/verify.py)

로컬 전용 Compose에서 `python3 scripts/verify.py concurrency`를 실행하고, AOF 재작성 전에 아래처럼 확인할 수 있다. `EVENT_ID`는 해당 시험의 100장 행사 번호로 바꾼다. 첫 쿼리로 발급 결과와 행사 번호를 찾는다.

```sql
SELECT coupon_id, COUNT(*) AS applications, SUM(state='ISSUED') AS issued,
       SUM(state='CLOSED') AS closed
FROM issue_request GROUP BY coupon_id
HAVING applications=1000 AND issued=100 AND closed=900 ORDER BY coupon_id DESC;
```

```sh
EVENT_ID=47
docker compose exec -T redis awk -v target="coupon:closed:$EVENT_ID" \
  '{sub(/\r$/, ""); if ($0==target && toupper(two)=="SET") n++; two=one; one=$0} END {print n+0}' \
  /data/appendonlydir/appendonly.aof.1.incr.aof
```

예시는 첫 번째 증분 파일 기준이다. 재작성으로 파일 번호가 바뀐 경우 해당 시험 동안 활성 상태였던 증분 파일을 지정한다.
