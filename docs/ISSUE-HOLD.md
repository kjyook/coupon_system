# D021 반복 실패한 신청의 자리를 보류하고 격리

2026년 12월 25일 · [실행 방법](../README.md) · [이전 정책 D020](ISSUE-BATCH.md)

## 고민과 결정

A 행사의 20번 신청만 DB 저장에 계속 실패한다. D020에서는 21번부터 모두 기다렸다. 20번을 실패 목록에 넣고 넘어가기만 하면 21번이 마지막 장을 가져가 20번이 순위를 잃는다.

**20번 몫의 한 장을 보류하고 뒤 신청을 계속 처리한다.** 뒤 신청은 보류분을 뺀 수량으로 판정한다. 재고의 기준은 Redis가 아니라 Kafka 기록 순서와 MySQL의 행사 행이다.

```text
총수량 = 발급(issued) + 보류(held) + 미발급 종료(forfeited) + 잔여
```

| 결정 | 이유 |
| --- | --- |
| 한 건으로 좁혀 3회 실패하면 보류한다. DB 연결 장애, 잠금 대기 시간 초과, 교착은 횟수에 넣지 않는다. | DB 전체 장애에서 신청을 한 건씩 보류하지 않는다. |
| 보류 수량, 실패 원문, 신청 상태, Kafka 처리 위치를 MySQL 한 트랜잭션으로 저장한다. 발급 실패를 Kafka DLT로 보내지 않는다. | DLT 전송과 보류는 한 번에 확정할 수 없다. 둘 중 하나만 남으면 자리나 신청을 잃는다. |
| 보류 저장도 실패하면 줄을 멈추고 처음부터 재시도한다. | 자리를 확보하지 못한 채 뒷사람이 앞서면 안 된다. |
| 보류된 사용자가 다른 번호로 신청하면 매진 전에는 `DUPLICATE`이고 `issuedCouponId`는 없다. 매진 뒤에는 다른 신청과 같이 `CLOSED`다. | 한 사람이 두 자리를 차지하지 못한다. |
| 거절한 자리는 매진 전이면 잔여로 돌리고, 보류분까지 합쳐 매진됐으면 미발급으로 끝낸다. | 매진 뒤 다시 열면 나중에 온 사람이 이미 마감 통보를 받은 사람을 앞선다. |
| 해석할 수 없는 메시지는 원문만 남기고 넘어간다. 자리는 보류하지 않는다. | 누구의 어느 행사 신청인지 믿을 수 없다. 이전에는 한 건이 파티션 전체를 멈췄다. |
| 토픽의 시각 설정이 `LogAppendTime`이 아니면 지금처럼 파티션을 멈춘다. | 메시지 한 건이 아니라 모든 신청에 해당하는 설정 오류다. |

매진은 되돌아가지 않는다. 보류분은 발급되거나 미발급으로 끝날 뿐 새 신청에 열리지 않으므로, Redis의 마감 표시를 지울 일이 없다.

## 테이블

```mermaid
erDiagram
    coupon ||--o{ issued_coupon : "발급"
    coupon ||--o{ issue_request : "신청 결과"
    issued_coupon |o--o{ issue_request : "발급·중복 결과가 가리킴"
    issue_request ||--o| recovery_job : "Kafka 위치로 연결"
    recovery_job ||--o{ admin_audit_log : "운영자 결정"
    coupon {
        bigint id PK
        int total_quantity
        int issued_quantity
        int held_quantity "보류"
        int forfeited_quantity "미발급 종료"
    }
    issued_coupon {
        bigint id PK
        bigint coupon_id UK "coupon_id + user_id"
        bigint user_id UK "coupon_id + user_id"
        enum status
    }
    issue_request {
        bigint coupon_id PK
        bigint user_id PK
        varchar request_id PK "Idempotency-Key"
        enum state
        bigint issued_coupon_id
        int source_partition
        bigint source_offset
    }
    recovery_job {
        bigint id PK
        varchar topic UK "topic + partition + offset"
        int partition_id UK
        bigint record_offset UK
        mediumtext payload "원문"
        boolean holds_seat
        enum state
        int attempts
        datetime next_attempt
    }
    admin_audit_log {
        bigint id PK
        bigint recovery_job_id FK
        varchar operator_id
        enum action
        varchar reason
        datetime created_at
    }
```

`issue_request`와 `issued_coupon`, `recovery_job` 사이는 외래 키 없이 값으로 연결한다. `Idempotency-Key`는 행사와 사용자 안에서만 유일하면 된다. 다른 사용자가 같은 번호를 써도 서로의 결과에 영향을 주지 않는다. [스키마](../infra/mysql/003-issue-hold.sql)

## 상태 전이

신청 한 건의 상태:

| 현재 | 계기 | 다음 | 수량 변화 |
| --- | --- | --- | --- |
| 미확정 | 정상 판정 | `ISSUED` | 발급 +1 |
| 미확정 | 중복·마감·기간 외·없는 행사 | `DUPLICATE`·`CLOSED`·`NOT_OPEN`·`NOT_FOUND` | 없음 |
| 미확정 | 발급 대상인데 3회 저장 실패 | `HELD` | 보류 +1 |
| `HELD` | 재처리 성공 | `ISSUED` | 보류 −1, 발급 +1 |
| `HELD` | 매진 전 운영자 거절 | `REJECTED` | 보류 −1 |
| `HELD` | 매진 후 운영자 거절 | `REJECTED` | 보류 −1, 미발급 종료 +1 |

복구 작업의 상태:

| 현재 | 계기 | 다음 |
| --- | --- | --- |
| `WAITING` | 예정 시각(1분, 5분, 15분)의 자동 재처리 실패 | `WAITING`, 세 번째 실패 뒤 `MANUAL` |
| `WAITING`·`MANUAL` | 운영자 재처리 요청 | `READY` |
| `READY` | 워커 재처리 실패 | `MANUAL` |
| `WAITING`·`READY` | 워커 재처리 성공 | `DONE` |
| `WAITING`·`MANUAL` | 운영자 거절 | `REJECTED` |

워커는 작업 행을 잠그고 발급과 `DONE`을 한 트랜잭션으로 확정한다. 도중에 종료되면 함께 롤백되어 이전 상태로 남는다. 그래서 "처리 중" 상태와 그 상태의 시간 초과를 회수하는 작업이 없다.

## API 계약

| 응답 | 의미 |
| --- | --- |
| 신청 `202` | Kafka가 접수했다. 같은 `Idempotency-Key`로 다시 보내도 결과는 하나다. |
| 신청 `409` | 매진이나 기간 종료가 알려진 행사의 새 신청이다. 중복 신청 여부는 접수 때 판정하지 않고 결과 조회의 `DUPLICATE`로 알려 준다. |
| 신청 `400` | 헤더나 접수 번호가 잘못됐다. |
| 결과 조회 `202` + `HELD` | 처리가 지연되고 있다. 매진 뒤 같은 번호로 다시 신청해도 같은 응답이다. |

운영자 API는 로컬 실습용이다. `X-Operator-Id`는 감사 로그에 남길 이름이며 **인증이 아니다**.

```sh
curl -s 'http://localhost:8080/admin/coupons/failed?afterId=0&limit=50'
curl -i -X POST -H 'X-Operator-Id: ops-1' -H 'Content-Type: application/json' \
  -d '{"reason":"제약 조건 수정 완료"}' http://localhost:8080/admin/coupons/failed/1/retry
curl -i -X POST -H 'X-Operator-Id: ops-1' -H 'Content-Type: application/json' \
  -d '{"reason":"부정 신청"}' http://localhost:8080/admin/coupons/failed/1/reject
```

재처리 요청은 `202`, 거절은 `200`이다. 상태를 조건으로 건 `UPDATE` 한 번이 한 명만 통과시키고, 나머지는 `409`를 받는다. 결정과 감사 로그는 함께 커밋한다. 쿠폰 사용 실패도 같은 목록에서 재처리할 수 있지만 거절은 발급 실패에만 된다.

## 코드

[격리 시점과 재시도](../src/main/java/coupon/worker/IssueDispatcher.java) · [보류와 발급 트랜잭션](../src/main/java/coupon/service/IssueDecisionService.java) · [수량 SQL](../src/main/java/coupon/repository/CampaignRepository.java) · [운영자 결정](../src/main/java/coupon/service/FailedJobService.java)

## 검증 결과

2026년 12월 25일, 로컬 Docker(API·워커·Kafka·Redis·MySQL 각 1개)에서 실행했다. 단위 시험 23건과 아래 통합 시험이 모두 통과했다.

| 시험 | 확인한 결과 |
| --- | --- |
| `hold` | 마지막 한 장을 보류한 채 워커를 강제 종료해도 그 자리가 유지됐다. 동시에 보낸 재처리 10건 중 1건만 수락되고 9건은 `409`, 감사 로그는 1행이었다. |
| `hold-reject` | 매진 전에 거절한 자리만 잔여로 돌아갔다. 동시에 보낸 거절 10건 중 1건만 수락됐다. |
| `hold-race` | 재처리와 거절을 동시에 5회 보냈고 매번 하나만 결정됐다. |
| `hold-load` | 100장 행사에 1,000명이 신청하고 2명이 실패했다. 98장 발급, 2장 보류를 거쳐 Kafka 순서의 앞 100명이 그대로 당첨됐다. |
| `hold-schedule` | 1분·5분·15분 자동 재처리 뒤 `MANUAL`이 되고, 운영자 재처리로 발급됐다. 예정 시각은 DB 값을 앞당겨 확인했다. |
| `unreadable` | 해석할 수 없는 메시지의 원문이 남고 같은 파티션의 뒤 신청이 발급됐다. |

```sh
python3 scripts/verify.py hold hold-reject hold-race hold-load hold-schedule unreadable
```

**함께 고친 문제.** Redis를 멈췄다 켠 직후 매진된 행사의 마감 표시가 Redis에 기록되지 않은 일이 있었다. Docker에서 멈춘 컨테이너의 이름은 조회되지 않고, JVM은 이 실패를 기본 10초 동안 기억한다. 발급 수량은 MySQL이 판정하므로 영향이 없지만 마감 뒤의 신청이 Kafka까지 들어갈 수 있다. 실패를 기억하는 시간을 1초로 줄였고, 실패했던 `redis use mysql` 순서를 두 번 다시 실행해 통과했다. 이 1초 안에는 같은 일이 생길 수 있다. 그때는 다음 마감 판정에서 표시를 다시 쓴다. [설정](../src/main/java/coupon/CouponApplication.java)
