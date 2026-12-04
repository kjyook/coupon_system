# k6 부하 테스트 가이드

## k6란?

k6는 Grafana Labs에서 만든 오픈소스 부하 테스트 도구입니다.

JavaScript로 테스트 스크립트를 작성하고 CLI로 실행합니다.

**브라우저 테스트(`load-test.html`)와의 차이점**

| 항목 | 브라우저 테스트 | k6 |
|------|--------------|-----|
| 동시 연결 수 | 최대 6개 (브라우저 제한) | 수천 개 가능 |
| 정확한 동시성 | 불완전 (일부 직렬화) | 완전한 동시성 보장 |
| 통계 지표 | 성공/실패 수만 | p95, p99, RPS 등 상세 지표 |
| 사용 난이도 | 즉시 사용 가능 | 설치 필요 |

---

## k6 설치

### macOS

```bash
brew install k6
```

### Windows

```bash
choco install k6
```

> Chocolatey가 없다면 https://k6.io/docs/get-started/installation 에서 MSI 인스톨러를 받아 설치할 수 있습니다.

### Linux (Ubuntu / Debian)

```bash
sudo gpg -k
sudo gpg --no-default-keyring \
  --keyring /usr/share/keyrings/k6-archive-keyring.gpg \
  --keyserver hkp://keyserver.ubuntu.com:80 \
  --recv-keys C5AD17C747E3415A3642D57D77C6C491D6AC1D69

echo "deb [signed-by=/usr/share/keyrings/k6-archive-keyring.gpg] \
  https://dl.k6.io/deb stable main" \
  | sudo tee /etc/apt/sources.list.d/k6.list

sudo apt-get update && sudo apt-get install k6
```

### Docker

```bash
docker pull grafana/k6
```

### 설치 확인

```bash
k6 version
# 출력 예시: k6 v0.53.0 (go1.22.2, darwin/arm64)
```

---

## k6-test.html 사용법

`k6-test.html`을 브라우저에서 열면 k6 스크립트를 자동으로 생성할 수 있습니다.

**전체 흐름**

```
① k6-test.html에서 파라미터 입력
        ↓
② 스크립트 자동 생성 (파라미터가 스크립트 내부에 하드코딩)
        ↓
③ [스크립트 다운로드] 버튼 클릭
        ↓
④ 터미널에서 k6 run <파일명>.js 실행
        ↓
⑤ 결과 확인
```

> 파라미터(쿠폰 ID, VU 수 등)는 **스크립트 안에 이미 반영**되어 있습니다. <br>
  실행 커맨드는 항상 `k6 run <파일명>.js`로 고정됩니다.

---

## 시나리오 1 — 동시 발급 테스트

**목적**: N명이 동시에 쿠폰을 요청할 때 쿠폰 수량만큼만 발급되는지 검증

### 파라미터

| 파라미터 | 설명 | 예시 |
|---------|------|------|
| **서버 URL** | 실행 중인 서버 주소 | `http://localhost:8080` |
| **쿠폰 ID** | 테스트할 쿠폰의 ID | `1` |
| **가상 유저 수 (VUs)** | 동시에 요청을 보내는 가상 사용자 수 | `100` |
| **반복 횟수 (iterations)** | VU 1명이 요청을 몇 번 반복할지 | `1` (보통 1로 고정) |
| **타임아웃 (ms)** | 요청 1건의 최대 대기 시간 | `10000` |

> **VU(Virtual User)**: k6에서 동시 요청을 수행하는 가상 사용자 단위입니다. <br>
> VUs=100이면 100명이 동시에 요청하는 상황을 시뮬레이션합니다.

> **User ID**: 매 요청마다 1~10,000,000 범위의 랜덤 값이 자동 생성됩니다. 직접 지정하지 않아도 됩니다.

### 생성되는 스크립트 구조

```js
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  scenarios: {
    concurrent_issue: {
      executor: 'shared-iterations', // ← 전체 iterations를 VU들이 나눠서 처리
      vus: 100,                       // ← 동시 실행 VU 수
      iterations: 100,               // ← 총 요청 수 (vus × iterations)
      maxDuration: '30s',
    },
  },
};

export default function () {
  const userId = Math.floor(Math.random() * 10_000_000) + 1; // 랜덤 User ID

  const res = http.post(
    `http://localhost:8080/api/coupons/1/issue`,
    JSON.stringify({ userId }),
    { headers: { 'Content-Type': 'application/json' }, timeout: '10000ms' }
  );

  check(res, {
    isSuccess: (r) => r.status === 200, // 성공 여부 체크
  });
}
```

**핵심 설정 — `shared-iterations` executor**

전체 iterations를 모든 VU가 공유합니다.

VUs=100, iterations=100이면 각 VU가 1번씩 요청을 보내 총 100건이 동시에 발사됩니다.

### 실행 방법

```bash
# 1. 스크립트 다운로드 (k6-test.html에서 버튼 클릭)

# 2. 터미널에서 실행
k6 run concurrent_test.js
```

### 기대 결과

| 쿠폰 수량 | VUs | 기대 결과 |
|---------|-----|---------|
| 100개 | 200 | checks 50% (성공 100 / 실패 100) |
| 100개 | 100 | checks 100% (전원 성공) |
| 100개 | 50  | checks 100% (전원 성공, 재고 50 남음) |

```
✅ checks 비율 = (쿠폰 수량 / VUs) × 100%
✅ 남은 재고  = 0  (쿠폰 수량 ≤ VUs인 경우)
```

---

## 시나리오 2 — 단일 유저 중복 요청 테스트

**목적**: 동일한 사용자가 N번 동시 요청해도 1번만 발급되는지 검증

### 파라미터

| 파라미터 | 설명 | 예시 |
|---------|------|------|
| **서버 URL** | 실행 중인 서버 주소 | `http://localhost:8080` |
| **쿠폰 ID** | 테스트할 쿠폰의 ID | `1` |
| **User ID** | 중복 요청을 보낼 사용자 ID | `1` |
| **요청 횟수 (VUs)** | 동시에 보낼 요청 수 | `10` |

### 생성되는 스크립트 구조

```js
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  scenarios: {
    single_user_duplicate: {
      executor: 'shared-iterations',
      vus: 10,
      iterations: 10,
      maxDuration: '30s',
    },
  },
};

const USER_ID = 1; // 고정 User ID

export default function () {
  const res = http.post(
    `http://localhost:8080/api/coupons/1/issue`,
    JSON.stringify({ userId: USER_ID }),
    { headers: { 'Content-Type': 'application/json' } }
  );

  check(res, {
    // 성공(200) 또는 중복 차단(409) 둘 다 의도된 동작
    isHandled: (r) => r.status === 200 || r.status === 409,
  });
}
```

> **왜 `isHandled`로 체크하나요?** <br>
> 이 테스트는 "성공 1건, 나머지 중복 차단"이 정상입니다.
> 성공(200)과 중복 차단(409) 모두 서버가 올바르게 처리한 응답이므로
> 두 케이스 모두 `check` 통과로 처리합니다.
> 진짜 오류(5xx, 네트워크 에러)만 실패로 잡습니다.

### 실행 방법

```bash
# 1. 재고 초기화 (이전 테스트 이력 제거)
#    load-test.html 또는 k6-test.html의 [재고 초기화] 버튼 클릭
#    → DB issued_coupons 삭제 + Redis 초기화

# 2. 스크립트 다운로드 후 실행
k6 run single_user_test.js
```

### 기대 결과

```
발급 성공:  1건   (HTTP 200)
중복 차단:  N-1건 (HTTP 409)
checks:    100%  (200 + 409 모두 통과)
남은 재고:  쿠폰 총량 - 1
```

---

## k6 결과 출력 읽는 법

k6 실행이 완료되면 아래와 같은 결과가 출력됩니다.

```
          /\      |‾‾| /‾‾/   /‾‾/
     /\  /  \     |  |/  /   /  /
    /  \/    \    |     (   /   ‾‾\
   /          \   |  |\  \ |  (‾)  |
  / __________ \  |__| \__\ \_____/ .io

  execution: local
     script: concurrent_test.js
     output: -

  scenarios: (100.00%) 1 scenario, 100 max VUs, 30s max duration

✓ checks.........................: 40.00% ✓ 40 ✗ 60
  data_received..................: 24 kB  2.4 kB/s
  data_sent......................: 13 kB  1.3 kB/s
  http_req_blocked...............: avg=1.2ms  min=1µs    med=4µs    max=120ms  p(90)=8µs    p(95)=15µs
  http_req_connecting............: avg=0.8ms  min=0s     med=0s     max=80ms   p(90)=0s     p(95)=0s
  http_req_duration..............: avg=45ms   min=10ms   med=38ms   max=320ms  p(90)=95ms   p(95)=120ms
    { expected_response:true }...: avg=38ms   min=10ms   med=30ms   max=180ms  p(90)=80ms   p(95)=100ms
  http_req_failed................: 60.00% ✓ 60 ✗ 40
  http_req_receiving.............: avg=0.1ms  min=20µs   med=80µs   max=2ms    p(90)=0.2ms  p(95)=0.3ms
  http_req_sending...............: avg=0.05ms min=10µs   med=40µs   max=1ms    p(90)=0.1ms  p(95)=0.2ms
  http_req_tls_handshaking.......: avg=0s     min=0s     med=0s     max=0s     p(90)=0s     p(95)=0s
  http_req_waiting...............: avg=44ms   min=10ms   med=37ms   max=318ms  p(90)=94ms   p(95)=119ms
  http_reqs......................: 100    10/s
  iteration_duration.............: avg=46ms   min=11ms   med=39ms   max=321ms  p(90)=96ms   p(95)=121ms
  iterations.....................: 100    10/s
  vus............................: 1      min=1   max=100
  vus_max........................: 100    min=100 max=100
```

### 주요 지표 설명

| 지표 | 설명 | 정상 기준 |
|------|------|---------|
| `checks` | `check()` 통과 비율 | 시나리오에 따라 다름 (아래 참고) |
| `http_req_duration avg` | 평균 응답 시간 | 낮을수록 좋음 |
| `http_req_duration p(95)` | 상위 5% 응답 시간 | 300ms 이하 권장 |
| `http_req_failed` | HTTP 오류 비율 | 재고 초과 실패는 정상 |
| `http_reqs` | 총 요청 수 / 초당 처리량 | - |
| `vus` | 실제 동시 실행된 VU 수 | 설정값과 일치해야 함 |

### `checks` 비율 해석

`checks` 라인은 스크립트의 `check()` 함수 통과/실패 비율입니다.

```
✓ checks.........................: 40.00% ✓ 40 ✗ 60
                                    ↑       ↑     ↑
                                  통과율  통과 수  실패 수
```

check 조건이 `r.status === 200`이므로 HTTP 200 응답만 통과로 집계됩니다.

```
총 100번 요청
├── ✓ 40건 → HTTP 200 (쿠폰 발급 성공)
└── ✗ 60건 → HTTP 200 아님 (재고 초과로 실패)
```

**쿠폰 수량별 기대 checks 비율** — `checks % = (쿠폰 수량 / VUs) × 100`

```
쿠폰 40개,  VUs 100  →  checks  40%  ✓ 40   ✗ 60
쿠폰 50개,  VUs 100  →  checks  50%  ✓ 50   ✗ 50
쿠폰 100개, VUs 100  →  checks 100%  ✓ 100  ✗ 0
쿠폰 100개, VUs 200  →  checks  50%  ✓ 100  ✗ 100
```

**단일 유저 중복 요청 테스트 (VUs 10)**
```
checks: 100.00% ✓ 10 ✗ 0
→ 성공 1건(200) + 중복 차단 9건(409) 모두 isHandled 통과 = 100%
```

### 응답 시간 분포 이해

```
avg   = 전체 평균 → 이상치에 민감
med   = 중앙값   → 실제 체감 속도에 가까움
p(90) = 90%의 요청이 이 시간 안에 완료됨
p(95) = 95%의 요청이 이 시간 안에 완료됨  ← 성능 기준으로 많이 사용
max   = 최대값   → 가장 느린 1건
```

---

## 주요 executor 종류

| executor | 동작 | 쿠폰 테스트 적합성 |
|----------|------|----------------|
| `shared-iterations` | 총 N번을 VU들이 나눠 처리 | ✅ 동시 발급 테스트에 적합 |
| `per-vu-iterations` | 각 VU가 N번씩 처리 | 중복 요청 테스트에 적합 |
| `constant-vus` | N초 동안 VU 유지 | 지속 부하 테스트에 적합 |
| `ramping-vus` | VU 수를 점진적으로 증가 | 스트레스 테스트에 적합 |

---

#### `shared-iterations` — 총량 분배

```js
executor: 'shared-iterations',
vus: 10,
iterations: 100, // 10명이 총 100번을 나눠서 처리
```

- 전체 iterations를 VU들이 경쟁하며 소진합니다.
- 빠른 VU가 더 많은 요청을 처리할 수 있습니다.
- **총 요청 수를 보장**해야 할 때 사용합니다.
- 쿠폰 동시 발급 테스트처럼 "딱 N건만 요청"하는 시나리오에 적합합니다.

```
VU1: ████████       (8번 처리)
VU2: ██████         (6번 처리)
VU3: ██████████████ (14번 처리)
...합계: 100번 보장
```

---

#### `per-vu-iterations` — VU별 고정 반복

```js
executor: 'per-vu-iterations',
vus: 10,
iterations: 5, // 10명이 각자 5번씩 = 총 50번
```

- 각 VU가 정확히 N번씩 실행합니다.
- 모든 VU가 동일한 횟수를 수행함을 보장합니다.
- **단일 유저 중복 요청 테스트**처럼 "동일 사용자가 정확히 N번 요청"할 때 적합합니다.

```
VU1: ①②③④⑤  (정확히 5번)
VU2: ①②③④⑤  (정확히 5번)
...합계: 50번 보장
```

> `shared-iterations`는 합계를 보장하고, `per-vu-iterations`는 각 VU의 횟수를 보장합니다.

---

#### `constant-vus` — 지속 부하

```js
executor: 'constant-vus',
vus: 50,
duration: '30s', // 30초 동안 50명이 계속 요청
```

- 지정한 시간 동안 VU 수를 고정으로 유지합니다.
- VU는 한 번 완료되면 즉시 다음 iteration을 시작합니다.
- 총 요청 수가 고정되지 않으므로 처리량은 응답 속도에 따라 달라집니다.
- **지속적인 부하**를 걸어 서버 안정성을 확인할 때 사용합니다.

```
시간:  0s ──────────────── 30s
VU1:  [요청][요청][요청]...
VU2:  [요청][요청][요청]...
VU50: [요청][요청][요청]...
```

---

#### `ramping-vus` — 점진적 부하 증가

```js
executor: 'ramping-vus',
startVUs: 0,
stages: [
  { duration: '10s', target: 50 }, // 0 → 50명으로 증가
  { duration: '20s', target: 50 }, // 50명 유지
  { duration: '10s', target: 0  }, // 50 → 0명으로 감소
],
```

- VU 수를 단계별로 조절합니다.
- 서버가 **어느 시점에 한계에 도달하는지** 파악할 때 유용합니다.
- 실제 트래픽 패턴(점점 몰리다가 빠지는 형태)을 시뮬레이션합니다.

```
VU수
 50 |        ████████████
 25 |    ████            ████
  0 |████                    ████
     0s  10s  20s  30s  40s
```

---

### 유용한 CLI 옵션

```bash
# 결과를 JSON 파일로 저장
k6 run --out json=result.json concurrent_test.js

# 요약 결과만 출력 (로그 최소화)
k6 run --quiet concurrent_test.js

# VU 수와 duration을 CLI에서 오버라이드
k6 run --vus 50 --duration 10s concurrent_test.js

# Docker로 실행
docker run --rm -i grafana/k6 run - < concurrent_test.js
```
