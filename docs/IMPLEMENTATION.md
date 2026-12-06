# 구현된 구조와 API 계약

## 영희가 마지막 쿠폰 한 장을 받는 과정

영희가 쿠폰 42의 발급을 신청하면 API는 사용자 7과 쿠폰 42를 Redis에 보낸다. Redis가 배정 요청들을 하나씩 실행한다. 먼저 실행된 유효 요청이 마지막 재고를 차지한다. 이때 Redis는 남은 수량 0, 사용자 7의 배정 번호, Kafka에 전달할 작업을 함께 남긴다. API는 Redis 디스크 동기화를 확인하고 영희에게 202와 배정 번호를 반환한다. 이제 영희의 앱을 종료해도 된다. [발급 판정 코드](../src/main/resources/redis/reserve.lua) · [디스크 확인](../src/main/java/coupon/infra/RedisCouponStock.java) · [발급 응답](../src/main/java/coupon/controller/CouponCommandController.java)

워커는 Redis Stream에서 작업을 읽어 배정 번호를 키로 Kafka에 보낸다. Kafka의 저장 확인을 받은 뒤에 Redis 작업을 완료 표시한다. 그사이에 워커가 꺼지면 다음 워커가 미확인 작업을 인수한다. Kafka에 같은 배정이 두 번 들어가도 MySQL의 쿠폰·사용자 조합과 배정 번호는 유일하다. 컨슈머는 기존 배정이면 끝내고, 신규 배정이면 보유 쿠폰 생성과 행사 발급 수량 증가를 한 트랜잭션으로 커밋한다. 이때부터 영희의 쿠폰함에 보인다. [Redis Stream 전달](../src/main/java/coupon/infra/RedisAllocationStream.java) · [발급·사용 트랜잭션](../src/main/java/coupon/service/CouponFulfillmentService.java)

## 영희가 이 쿠폰을 주문에 사용하는 과정

앱은 주문 번호, 할인 전 금액, 처음 한 번 만든 사용 요청 번호를 보낸다. Spring은 Kafka가 사용 요청을 기록하면 202를 반환한다. 워커가 나중에 읽더라도 최초 Kafka 기록 시각을 기준으로 사용 기한을 판정한다. 워커는 해당 보유 쿠폰 행을 잠그고 사용 조건을 확인한다. 사용 성공 시 MySQL이 쿠폰 상태, 할인 결과, 주문별 사용 이력을 함께 확정한다. 다른 주문이 같은 쿠폰의 잠금을 이미 잡고 있으면 뒤의 요청은 즉시 COUPON_BUSY가 된다. [사용 요청](../src/main/java/coupon/controller/CouponCommandController.java) · [상태 조회](../src/main/java/coupon/controller/CouponQueryController.java) · [테이블과 유일성 제약](../infra/mysql/001-schema.sql)

같은 사용자가 같은 요청 번호로 재전송하면 처음 접수한 주문·금액·접수 시각·결과가 유지된다. 같은 번호에 다른 금액을 담아 보내도 할인은 다시 적용되지 않는다. 조회 시 반환된 원래 금액으로 어느 제출이 유효했는지 확인할 수 있다. 새로운 주문 또는 금액의 요청에는 새 요청 번호가 필요하다.

## API에서 상태를 읽는 곳

| 궁금한 점 | 요청 | 읽는 기록과 응답 |
| --- | --- | --- |
| 지금 신청할 자리가 있는가 | 발급 가능 목록·잔여 수량 | 목록은 MySQL의 활성 행사와 Redis의 잔여 수량을 조합한다. 남은 수량은 Redis 배정 즉시 줄어든다. |
| 특정 행사에서 내 몫이 확보됐는가 | 발급 상태 조회 | 본인의 보유 쿠폰이 MySQL에 있으면 ISSUED, Redis 배정만 있으면 PROCESSING, 양쪽을 정상 조회해 모두 없으면 NOT_APPLIED다. |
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

`CouponFulfillmentService`는 발급 또는 사용 결과와 Kafka 처리 위치를 같은 트랜잭션에서 기록한다. 사용 컨슈머는 결과 확정 전에 최초 요청과 접수 시각을 먼저 커밋한다. `CouponRecoveryService`는 실패 원문 보존과 인계 위치 기록을 함께 커밋하고, 재처리할 때는 확정 결과와 복구 작업의 완료 상태를 함께 커밋한다. [확정 트랜잭션](../src/main/java/coupon/service/CouponFulfillmentService.java) · [복구 트랜잭션](../src/main/java/coupon/service/CouponRecoveryService.java)

## 장애를 조사할 때 따라갈 기록

| 마지막으로 확인한 기록 | 다음 담당과 동작 |
| --- | --- |
| Redis에 배정 번호와 Stream 항목이 있다 | 전달 워커가 Kafka 전송을 확인한다. Kafka에 이미 도착했을 가능성이 있어도 같은 배정 번호로 재전송한다. |
| Kafka에는 원본이 있고 MySQL에 아직 결과가 없다 | 컨슈머가 읽어 DB에 저장한다. DB 전체가 중단됐다면 원본 위치를 유지하고 복구를 기다린다. |
| 한 요청만 반복해서 실패한다 | 최초 포함 3회 후 실패 전용 토픽(DLT)에 보낸다. 복구 워커가 원문을 MySQL에 보존하고 1분·5분·15분 후 다시 처리한다. 이후 MANUAL이 되면 원인 수정 후 같은 작업을 재개한다. |
| MySQL에 결과 또는 원본을 가진 복구 작업이 있다 | 워커가 해당 Kafka 위치의 인계를 기록한다. 같은 파티션의 앞선 위치도 모두 인계됐고 담당 컨슈머가 통과했으면 그 구간을 정리한다. 구간의 끝은 MySQL에도 보존해 브로커 재시작 뒤 오래된 기록이 다시 보여도 정리를 이어간다. |

[컨슈머 재시도](../src/main/java/coupon/service/CouponProcessingService.java) · [복구 작업](../src/main/java/coupon/service/CouponRecoveryService.java) · [Kafka 정리](../src/main/java/coupon/service/KafkaLogCleanupService.java) · [실제 장애 시험 결과](DEVELOPMENT.md#결과)
