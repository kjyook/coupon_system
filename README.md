# 선착순 쿠폰 발급 시스템

같은 Kafka 파티션에서 행사 A의 발급이 MySQL 잠금에 막히면, 다른 행사 B의 신청자도 기다려야 할까? 이 프로젝트는 쿠폰 ID별 대기열로 같은 행사의 선착순을 지키면서 다른 행사를 병렬 처리한다. 초기 Ring 4칸으로 A의 잠금을 1초 유지한 로컬 시험에서 B의 접수 후 결과 API 확인 중앙값은 Spring `asyncAcks` 1,034ms, Ring Buffer 16ms, Confluent Parallel Consumer 17ms였다. 현재 화면의 1.5초 재조회 간격에서는 세 방식 모두 약 1.51초에 결과가 보였다. [B 신청자의 대기시간과 실험 근거](docs/experiments/issue-latency/README.md)

쿠폰이 한 장 남았을 때 민지, 민지, 준호 순서로 신청이 들어오면 누가 받을까? 이 시스템은 같은 행사의 신청을 Kafka 한 파티션에 기록한다. 워커가 앞에서부터 읽고 MySQL에서 발급을 확정한다. 쿠폰이 두 장이었다면 첫 번째 민지와 준호가 한 장씩 받는다. 민지의 두 번째 신청은 재고를 소모하지 않는다.

| 구성 | 맡은 일 |
| --- | --- |
| Spring API | 신청을 Kafka에 보내고 기록 확인 후 접수 번호와 HTTP 202를 돌려준다. 브라우저는 그 번호로 결과를 자동 조회한다. |
| Kafka | 행사 ID로 파티션을 선택한다. 같은 행사에서는 오프셋이 순서이고, 브로커 기록 시각이 신청 기간 판정 기준이다. |
| MySQL | 신청 결과·사용자별 발급·발급 수량·처리 위치를 한 트랜잭션에 기록한다. 쿠폰함과 할인 이력도 여기서 조회한다. |
| Redis | 확정된 행사 마감과 화면용 잔여 수량을 캐시한다. 마감이 알려진 행사의 신규 신청을 Kafka 앞에서 돌려보낸다. |

신규 발급 워커는 공용 스레드 4개로 서로 다른 쿠폰을 병렬 처리한다. 같은 쿠폰은 이미 대기 중인 신청을 앞에서 최대 32건 꺼내 한 번의 MySQL 트랜잭션에서 순서대로 판정한다. 한 명만 있으면 바로 시작한다. [배치 처리와 복구 검증](docs/ISSUE-BATCH.md)

기본 `ring` 모드의 `WORK` 설정은 파티션당 미완료 작업을 최대 32건, Kafka 커밋을 확인하기 전의 위치를 최대 4,096건 보관한다. 같은 파티션의 101번이 막혀도 102~132번이 끝나면 작업 자리를 다시 써서 133번 이후를 처리한다. 재시작 위치는 101에 두고 그 뒤의 완료 정보만 Kafka 커밋 메타데이터에 갱신한다. [한도와 장애 복구](docs/DESIGN.md#d019-완료된-발급-작업의-자리-재사용)

| Compose 환경 변수 | 기본값 | 의미 |
| --- | --- | --- |
| `COUPON_ISSUE_POLL_SIZE` | 16 | 한 번에 받는 최대 건수. OFF의 실제 상한은 4건 |
| `COUPON_ISSUE_BATCH_SIZE` | 32 | 같은 쿠폰에 대해 한 번에 판정할 신청 수의 상한 |
| `COUPON_ISSUE_REUSE` | `WORK` | `OFF`로 바꾸면 작업과 커밋 추적에 기존 4칸을 함께 사용한다. |
| `COUPON_ISSUE_WORK_LIMIT` | 32 | 행사별로 실행 중이거나 대기 중인 작업을 파티션 단위로 합한 한도 |
| `COUPON_ISSUE_TRACKING_LIMIT` | 4096 | 완료 후 커밋을 기다리는 건을 포함한 파티션별 추적 한도 |

`WORK`에서는 poll 상한 ≤ 작업 한도 ≤ 추적 한도로 설정한다. 비교용 Spring 모드는 같은 발급 코드로 수동 승인과 `asyncAcks`를 사용한다. 전체 서비스를 기동한 뒤 `COUPON_ISSUE_MODE=spring COUPON_ISSUE_POLL_SIZE=4 docker compose up -d --build worker`로 워커를 비교 모드로 전환한다. poll과 배치 상한은 각각 1~32건으로 설정한다. [모드별 실험](docs/experiments/issue-offset/compare.py) · [행사별 병렬 처리 설계](docs/DESIGN.md#d018-행사별-순차-실행과-파티션별-재시작-위치)

## 실행

빈 볼륨에서 Docker Compose로 시작하면 100장 한정 행사가 생성된다. [쿠폰 신청 화면](http://localhost:8080/)에서 행사 번호와 테스트 사용자 번호를 입력한다.

```sh
docker compose up -d --build
docker compose ps
curl -s http://localhost:8080/api/coupons/available
```

API와 워커는 같은 Java 17 코드를 서로 다른 Spring 프로필로 실행한다. 기본 로컬 포트는 API 8080, MySQL 3306, Redis 6379, Kafka 9092다. 환경 변수 `API_PORT`, `MYSQL_PORT`, `REDIS_PORT`, `KAFKA_PORT`로 바꿀 수 있다. MySQL의 시각은 UTC다. `docker compose down` 후 다시 시작하면 같은 프로젝트의 데이터를 이어 쓴다.

### 이전 Redis 배정 버전에서 전환할 때

1. 기존 API의 신규 접수를 중단하고 기존 워커로 이미 약속한 배정을 끝까지 처리한다. Redis의 `XLEN coupon:allocations`가 0, 기존 `coupon-issuance` 그룹의 `coupon.issue` 지연이 0인지 확인한다. `coupon.issue.dlt`도 복구 그룹이 모두 읽고 `recovery_job`의 기존 발급 작업이 모두 완료되어야 한다. 기존 동기 배정과 신규 신청이 같은 잔여 수량을 쓰므로 이 순서가 중요하다.
2. 기존 MySQL 볼륨에는 아래 SQL을 한 번 적용한다. 빈 볼륨에는 Compose가 자동 적용한다.
3. Kafka를 재시작해 시작 스크립트가 `coupon.issue.requests` 토픽을 생성하도록 한 뒤 새 API와 워커를 기동한다. 기존 보유 쿠폰과 사용 이력은 계속 조회할 수 있다.

```sh
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -u "$MYSQL_USER" "$MYSQL_DATABASE"' < infra/mysql/002-issue-request.sql
docker compose restart kafka
docker compose up -d --build api worker
```

## 요청 예시

로컬 실습에서는 양의 정수 `X-User-Id` 헤더로 사용자를 지정한다. 호출자가 최초 전송 전에 `Idempotency-Key`를 정해 두면 응답을 잃어도 같은 번호로 재시도할 수 있다. 허용 문자는 영문, 숫자, 밑줄과 하이픈이고 길이는 1~64자다. 생략하면 서버가 생성한다.

```sh
curl -i -X POST -H 'X-User-Id: 7' -H 'Idempotency-Key: demo-001' http://localhost:8080/api/coupons/1/issue
curl -i -H 'X-User-Id: 7' http://localhost:8080/api/coupons/1/issue-requests/demo-001
curl -s -H 'X-User-Id: 7' http://localhost:8080/api/coupons/users/7
```

- 신청의 **202**는 Kafka가 접수를 확인했다는 뜻이다. `Location`은 본인의 결과 조회 주소다. Kafka 확인에 실패하면 503이고, 같은 번호로 다시 보낼 수 있다.
- 결과 조회는 확정되면 **200**과 `ISSUED`, `DUPLICATE`, `CLOSED`, `NOT_OPEN`, `NOT_FOUND` 중 하나를 반환한다. MySQL에 결과가 없으면 **202**와 `UNCONFIRMED`다. 여기에는 아직 처리되지 않은 번호와 제출된 적 없는 번호가 모두 해당한다.
- 마감이 캐시된 행사의 새 신청에는 **409**와 “마감된 행사입니다.”를 반환한다. 기존 접수 번호로 재시도하면 저장된 원래 결과를 준다. 화면은 처음 만든 번호에만 `?newOnly=true`를 사용해 마감 후 MySQL 조회도 생략한다. 전송 결과가 불확실한 재시도에는 이 옵션을 빼야 한다.
- 같은 사용자가 새 번호로 다시 신청하면, 열린 행사에서는 `DUPLICATE`, 마감 후에는 `CLOSED`가 된다. 다른 사용자의 접수 번호로는 그 사용자의 결과를 조회할 수 없다.

쿠폰함의 `issuedCouponId`가 1일 때 다음과 같이 주문에 사용할 수 있다.

```sh
curl -i -X POST -H 'X-User-Id: 7' -H 'Content-Type: application/json' \
  -d '{"requestId":"U17","orderId":9001,"orderAmount":20000}' \
  http://localhost:8080/api/coupons/1/use
curl -s -H 'X-User-Id: 7' http://localhost:8080/api/coupons/use-requests/U17
```

| 추가 조회 API | 결과 |
| --- | --- |
| `GET /api/coupons/available` | MySQL 기준 기간 내 활성 행사와 잔여 수량 |
| `GET /api/coupons/{id}/stock` | 화면용 잔여 수량. 양수는 Redis에 1초간 캐시하고 확정 품절을 우선한다. |
| `GET /api/coupons/{id}/issue-status` | 본인의 보유 쿠폰, 또는 해당 행사에서 마지막으로 확정된 신청 상태 |
| `GET /api/coupons/users/{id}/usable` | 본인이 보유한 미사용·유효 기간 내 쿠폰 |

## 마지막 한 장과 장애 복구

- 같은 행사의 신청은 파티션 하나에서 순서대로 처리한다. Kafka 기록 시각이 시작 시각 이상, 종료 시각 미만이면 기간 내 신청이다. 워커가 마감 뒤 재시작해도 접수 시각을 그대로 사용한다. 진행 중인 행사의 파티션 매핑과 수량은 고정한다. 추가 물량은 새 행사로 연다.
- MySQL 작업이 실패하면 워커가 그 오프셋에서 재시도한다. DB가 복구되면 앞선 신청이 먼저 마지막 한 장을 받을 수 있다. 다른 행사는 미커밋 버퍼에 빈칸이 있으면 진행할 수 있다. 다음 poll에 필요한 공간이 모자라면 해당 파티션의 추가 수신을 멈춘다.
- 마지막 장을 발급한 DB 트랜잭션이 커밋된 뒤 Redis에 마감을 표시한다. 캐시가 늦거나 Redis가 중단되면 추가 신청이 Kafka에 들어갈 수 있다. MySQL에서 마감으로 확정하며 발급 수량은 증가하지 않는다. 마감 표시의 TTL은 24시간이다.
- Redis는 기존 Stream 배정의 복구를 위해 Compose에서 AOF를 유지한다. 새 발급 경로에서는 같은 마감 키를 한 번만 쓰도록 했다. 1,000건 접수 시험의 행사별 AOF 기록 수와 재현 명령은 [Redis 쓰기 검증](docs/IMPLEMENTATION.md#마감-후-redis-쓰기가-901회-발생한-이유)에 있다.
- 기존 쿠폰 사용 요청은 Kafka 최초 접수 시각으로 사용 기한을 판정한다. 할인·사용 이력은 MySQL에서 함께 확정한다. 사용 및 이전 버전 배정의 개별 실패는 3회 시도 후 DLT로 인계한다. 복구가 `MANUAL`로 끝났다면 원인 수정 후 아래 SQL로 재개한다.

```sql
UPDATE recovery_job SET state='WAITING', attempts=0, next_attempt=UTC_TIMESTAMP(3)
WHERE id=123 AND state='MANUAL';
```

## 검증

통합 시험은 독립된 행사 데이터를 만들고 해당 프로젝트의 컨테이너를 중지·재시작한다. 전용 포트와 `coupon-it-*` 프로젝트를 사용한다.

```sh
./gradlew test
export COMPOSE_PROJECT_NAME=coupon-it-local API_PORT=48081 MYSQL_PORT=43307 REDIS_PORT=46380 KAFKA_PORT=49093
docker compose up -d --build
python3 scripts/verify.py
python3 docs/experiments/issue-offset/verify_reuse.py
python3 docs/experiments/issue-offset/verify_batch.py
docker compose down
```

`verify_reuse.py`는 기본 WORK 설정에서 A 한 건을 잠그고 같은 파티션의 B 64건을 처리한다. 잠금을 그대로 해제하는 경우와 워커를 강제 종료한 뒤 재시작하는 경우를 검증한다.

기본 WORK 설정에서 `verify_batch.py`는 개별 요청 오류와 워커·MySQL·Kafka 강제 종료를 재현한다. 테스트용 MySQL 제약 조건과 트리거를 만들고 제거하므로 위의 격리된 프로젝트에서만 실행한다.

개별 시나리오는 `python3 scripts/verify.py concurrency period issue-order`처럼 실행한다. 동시 신청 시험은 실제 Kafka 오프셋과 당첨자를 대조하고, 순서 복구 시험은 첫 신청의 DB 저장만 반복 실패시켜 뒤 신청이 마지막 장을 먼저 가져가는지 검사한다. 로컬 Compose의 Kafka는 단일 브로커다.

[과제 원문](docs/ASSIGNMENT.md) · [초기 단계별 설계](docs/DESIGN.md) · [구현 상세](docs/IMPLEMENTATION.md) · [이전 버전 실험 기록](docs/DEVELOPMENT.md)
