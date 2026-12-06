#!/usr/bin/env python3
"""Run against an isolated coupon-it-* Compose project. Creates a fresh event per scenario."""

import argparse
import asyncio
import collections
import http.client
import json
import os
import re
import resource
import subprocess
import time
import uuid
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PORT = int(os.environ.get("API_PORT", "48081"))
PROJECT = os.environ.get("COMPOSE_PROJECT_NAME", "coupon-it-local")
ENV = dict(
    os.environ,
    API_PORT=str(PORT),
    MYSQL_PORT=os.getenv("MYSQL_PORT", "43307"),
    REDIS_PORT=os.getenv("REDIS_PORT", "46380"),
    KAFKA_PORT=os.getenv("KAFKA_PORT", "49093"),
)


def compose(*args, input_text=None):
    return subprocess.run(
        ["docker", "compose", "-p", PROJECT, *map(str, args)],
        cwd=ROOT,
        env=ENV,
        input=input_text,
        text=True,
        capture_output=True,
        timeout=150,
        check=True,
    ).stdout.strip()


def sql(statement):
    return compose(
        "exec",
        "-T",
        "mysql",
        "sh",
        "-c",
        'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --default-character-set=utf8mb4 -N -B -u "$MYSQL_USER" "$MYSQL_DATABASE"',
        input_text=statement,
    )


def redis(*args):
    return compose("exec", "-T", "redis", "redis-cli", "--raw", *args)


def api(path, user=1, payload=None, method="GET"):
    conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=25)
    try:
        body = json.dumps(payload) if payload is not None else None
        headers = {"Content-Type": "application/json"}
        if user is not None:
            headers["X-User-Id"] = str(user)
        conn.request(method, "/api/coupons/" + path, body, headers)
        res = conn.getresponse()
        return res.status, json.loads(res.read())
    finally:
        conn.close()


def until(check, seconds=90):
    end = time.monotonic() + seconds
    last = None
    while time.monotonic() < end:
        try:
            last = check()
            if last:
                return last
        except (
            OSError,
            ValueError,
            subprocess.SubprocessError,
            http.client.HTTPException,
        ) as exc:
            last = str(exc)
        time.sleep(0.25)
    raise AssertionError(f"condition timed out: {last}")


def campaign(quantity=100):
    event = int(
        sql(f"""INSERT INTO coupon(name, coupon_type, discount_value, max_discount_amount,
        min_order_amount,total_quantity,valid_days,start_date,end_date) VALUES
        ('통합검증','PERCENTAGE',15,5000,1000,{quantity},7,UTC_TIMESTAMP(3)-INTERVAL 1 HOUR,
        UTC_TIMESTAMP(3)+INTERVAL 1 DAY); SELECT LAST_INSERT_ID();""")
    )
    until(lambda: api(f"{event}/stock")[0] == 200)
    return event


async def burst(event, users, use_requests=None):
    gate = asyncio.Event()

    async def request(user):
        await gate.wait()
        begin = time.perf_counter()
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", PORT), 30
        )
        try:
            if use_requests is None:
                path, payload = f"{event}/issue", b""
            else:
                owned, request_id = use_requests[user]
                path, payload = (
                    f"{owned}/use",
                    json.dumps(use_body(request_id)).encode(),
                )
            writer.write(
                (
                    f"POST /api/coupons/{path} HTTP/1.0\r\nHost: localhost\r\n"
                    f"X-User-Id: {user}\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
                ).encode()
                + payload
            )
            await writer.drain()
            raw = await asyncio.wait_for(reader.read(), 40)
            header, body = raw.split(b"\r\n\r\n", 1)
            return (
                user,
                int(header.split()[1]),
                json.loads(body),
                (time.perf_counter() - begin) * 1000,
            )
        finally:
            writer.close()
            await writer.wait_closed()

    tasks = [asyncio.create_task(request(user)) for user in users]
    await asyncio.sleep(0)
    gate.set()
    return await asyncio.gather(*tasks)


def winners(rows):
    return {(u, b["data"]["allocationId"]) for u, status, b, _ in rows if status == 202}


def redis_winners(event):
    lines = redis("HGETALL", f"coupon:{event}:winners").splitlines()
    return {(int(u), aid) for u, aid in zip(lines[::2], lines[1::2])}


def db_winners(event):
    result = sql(
        f"SELECT user_id,allocation_id FROM issued_coupon WHERE coupon_id={event}"
    )
    return {
        (int(user), aid)
        for user, aid in (line.split("\t") for line in result.splitlines())
    }


def check_final(event, expected, remaining):
    assert redis_winners(event) == expected
    until(lambda: db_winners(event) == expected)
    assert int(sql(f"SELECT issued_quantity FROM coupon WHERE id={event}")) == len(
        expected
    )
    assert int(
        sql(f"SELECT COUNT(*) FROM issued_coupon WHERE coupon_id={event}")
    ) == len(expected)
    assert api(f"{event}/stock")[1]["data"]["remaining"] == remaining


def concurrency():
    for people, count, error in [
        (list(range(1, 1001)), 100, "쿠폰 재고가 소진되었습니다."),
        ([7] * 100, 1, "이미 발급받은 쿠폰입니다."),
    ]:
        event = campaign()
        start = time.perf_counter()
        rows = asyncio.run(burst(event, people))
        statuses = collections.Counter(r[1] for r in rows)
        assert statuses == {202: count, 409: len(people) - count}, statuses
        assert all(r[2]["message"] == error for r in rows if r[1] == 409)
        expected = winners(rows)
        assert len(expected) == count
        check_final(event, expected, 100 - count)
        for status in (202, 409):
            times = sorted(r[3] for r in rows if r[1] == status)
            print(
                f"HTTP {status}: {len(times)} requests, p95 {times[(95 * len(times) - 1) // 100]:.0f} ms",
                flush=True,
            )
        print(
            f"PASS {len(people)} requests; {count} matching allocations; final observed "
            f"{time.perf_counter() - start:.2f}s",
            flush=True,
        )


def redis_restart():
    event = campaign()
    first = winners(asyncio.run(burst(event, range(1, 81))))
    assert len(first) == 80
    check_final(event, first, 20)
    compose("stop", "worker")
    try:
        last = winners(asyncio.run(burst(event, range(81, 101))))
        assert len(last) == 20
        expected = first | last
        assert db_winners(event) == first and redis_winners(event) == expected
        compose("kill", "-s", "SIGKILL", "redis")
        compose("start", "redis")
        until(lambda: redis("PING") == "PONG")
        assert redis_winners(event) == expected
        # Redis can be ready locally before the API reconnects to its container address.
        until(lambda: api(f"{event}/stock")[0] == 200)
        rejected = api(f"{event}/issue", user=101, method="POST")
        assert (
            rejected[0] == 409
            and rejected[1]["message"] == "쿠폰 재고가 소진되었습니다."
        ), rejected
    finally:
        compose("start", "worker")
    check_final(event, expected, 0)
    print("PASS Redis crash: original 80 + 20, no client retries", flush=True)


def stock_contracts():
    def success(data):
        return 200, {"success": True, "data": data, "message": None}

    def error(code, message):
        return code, {"success": False, "data": None, "message": message}

    assert api("999999999/issue", method="POST")[0] == 404
    not_found = error(404, "쿠폰을 찾을 수 없습니다.")
    assert api("-1/stock") == not_found
    assert api("-1/issue-status", 7) == not_found
    event = campaign(1)
    stock_path = f"{event}/stock"
    status_path = f"{event}/issue-status"
    assert api(stock_path, user=None) == success({"couponId": event, "remaining": 1})
    assert any(
        row["coupon"]["id"] == event and row["coupon"]["name"] == "통합검증"
        for row in api("available")[1]["data"]
    )
    invalid_input = error(400, "요청 값이 올바르지 않습니다.")
    assert api("invalid/stock") == invalid_input
    assert api(status_path, user=None) == invalid_input
    assert api(status_path, "invalid") == invalid_input
    assert api(status_path, 0) == error(400, "양의 정수가 필요합니다.")
    assert api(status_path, 7) == success({"status": "NOT_APPLIED"})
    issued = api(f"{event}/issue", 7, method="POST")
    assert issued[0] == 202
    aid = issued[1]["data"]["allocationId"]
    until(lambda: api(status_path, 7)[1]["data"]["status"] == "ISSUED")
    issued_coupon_id = int(
        sql(f"SELECT id FROM issued_coupon WHERE coupon_id={event} AND user_id=7")
    )
    issued_status = success(
        {"status": "ISSUED", "issuedCouponId": issued_coupon_id, "allocationId": aid}
    )
    assert api(status_path, 7) == issued_status
    assert api(status_path, 8) == success({"status": "NOT_APPLIED"})
    assert api(stock_path) == success({"couponId": event, "remaining": 0})
    assert all(row["coupon"]["id"] != event for row in api("available")[1]["data"])
    assert api("users/7", 8)[0] == 403

    redis("HSET", f"coupon:{event}", "open", "0")
    try:
        stock_not_ready = error(503, "쿠폰 재고를 확인할 수 없습니다.")
        assert api(stock_path) == stock_not_ready
        assert api(status_path, 8) == stock_not_ready
        assert api(status_path, 7) == issued_status
    finally:
        redis("HSET", f"coupon:{event}", "open", "1")

    expired = int(
        sql("""INSERT INTO coupon(name,coupon_type,discount_value,total_quantity,valid_days,start_date,end_date)
        VALUES('ended','FIXED_AMOUNT',100,100,1,UTC_TIMESTAMP(3)-INTERVAL 2 DAY,UTC_TIMESTAMP(3)-INTERVAL 1 DAY);
        SELECT LAST_INSERT_ID()""")
    )
    until(lambda: api(f"{expired}/issue", method="POST")[0] == 400)
    print("PASS stock and issue status contracts, available list, wallet ownership", flush=True)


def use_body(key, order=9001, amount=19999):
    return {"requestId": key, "orderId": order, "orderAmount": amount}


def submit(owned, user, data):
    assert api(f"{owned}/use", user, data, "POST")[0] == 202


def status(user, key):
    code, response = api("use-requests/" + key, user)
    if code == 503:
        return {"status": "UNAVAILABLE"}
    assert code == 200, response
    return response["data"]


def mint(user):
    event = campaign(1)
    result = api(f"{event}/issue", user, method="POST")
    assert result[0] == 202, result
    until(lambda: len(db_winners(event)) == 1)
    return int(sql(f"SELECT id FROM issued_coupon WHERE coupon_id={event}"))


def redemption():
    user = 7001
    owned = mint(user)
    key = uuid.uuid4().hex
    wallet = next(row for row in api(f"users/{user}/usable", user)[1]["data"] if row["issuedCouponId"] == owned)
    assert all(datetime.fromisoformat(wallet[field]).tzinfo is None for field in ("issuedAt", "expiredAt"))
    assert wallet["usedAt"] is None
    original = use_body(key)
    submit(owned, user, original)
    submit(owned, user, original)
    submit(owned, user, use_body(key, amount=25000))
    until(lambda: status(user, key)["status"] == "USED")
    result = status(user, key)
    assert all(datetime.fromisoformat(result[field]).tzinfo is None for field in ("acceptedAt", "usedAt"))
    assert (result["discountAmount"], result["orderAmount"], result["finalAmount"]) == (
        2999,
        19999,
        17000,
    ), result
    assert (
        int(
            sql(
                f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}"
            )
        )
        == 1
    )
    other = uuid.uuid4().hex
    submit(owned, user, use_body(other, 9002))
    until(lambda: status(user, other).get("reason") == "ALREADY_USED")
    assert all(
        row["issuedCouponId"] != owned
        for row in api(f"users/{user}/usable", user)[1]["data"]
    )
    wallet = api(f"users/{user}", user)
    assert any(row["issuedCouponId"] == owned and row["status"] == "USED" for row in wallet[1]["data"])
    assert api(f"users/{user}/usable;view=mobile", user) == wallet
    print(
        "PASS use replay, conflicting amount, discount, second order and lists",
        flush=True,
    )


def database_outage():
    user = 7002
    owned = mint(user)
    event = int(sql(f"SELECT coupon_id FROM issued_coupon WHERE id={owned}"))
    key = uuid.uuid4().hex
    compose("stop", "mysql")
    try:
        compose("restart", "api")
        until(lambda: api(f"{owned}/use", user, use_body(key), "POST")[0] == 202, 100)
        assert api(f"users/{user}", user)[0] == 503
        assert api(f"{event}/stock")[0] == 200
        assert api(f"{event}/issue-status", user) == (
            503,
            {"success": False, "data": None, "message": "일시적으로 처리할 수 없습니다."},
        )
    finally:
        compose("start", "mysql")
    until(lambda: status(user, key)["status"] == "USED", 120)
    assert (
        int(
            sql(
                f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}"
            )
        )
        == 1
    )
    print("PASS API cold start and Kafka acceptance while MySQL down", flush=True)


def kafka_offsets(topic, when="latest"):
    value = compose(
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server",
        "localhost:29092",
        "--topic",
        topic,
        "--time",
        when,
    )
    return {
        int(parts[1]): int(parts[2])
        for line in value.splitlines()
        if (parts := line.split(":"))[0] == topic
    }


def lost_ack():
    event = campaign(1)
    compose("stop", "worker")
    try:
        user = 8001
        allocation = api(f"{event}/issue", user, method="POST")[1]["data"][
            "allocationId"
        ]
        # A relay received this pending entry and published it, but never XACKed it.
        lines = redis(
            "XREADGROUP",
            "GROUP",
            "issue-relay",
            "interrupted-test-relay",
            "COUNT",
            1,
            "STREAMS",
            "coupon:allocations",
            ">",
        ).splitlines()
        fields = dict(zip(lines[2::2], lines[3::2]))
        assert fields["allocationId"] == allocation, fields
        payload = {
            "couponId": event,
            "userId": user,
            "allocationId": allocation,
            "allocatedAt": int(fields["allocatedAt"]),
        }
        before = sum(kafka_offsets("coupon.issue").values())
        compose(
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server",
            "localhost:29092",
            "--topic",
            "coupon.issue",
            "--property",
            "parse.key=true",
            input_text=allocation + "\t" + json.dumps(payload) + "\n",
        )
    finally:
        compose("start", "worker")
    until(lambda: sum(kafka_offsets("coupon.issue").values()) >= before + 2)
    check_final(event, {(user, allocation)}, 0)
    print(
        "PASS Kafka already recorded + no Redis XACK: two messages, one owned coupon",
        flush=True,
    )


def expiry_and_lock():
    user = 7100
    owned = mint(user)
    key = uuid.uuid4().hex
    before_expiry = use_body(key)
    compose("stop", "worker")
    try:
        submit(owned, user, before_expiry)
        # Move only this fixture's expiry between its first record and its duplicate.
        time.sleep(0.05)
        sql(f"UPDATE issued_coupon SET expired_at=UTC_TIMESTAMP(3) WHERE id={owned}")
        submit(owned, user, before_expiry)
    finally:
        compose("start", "worker")
    until(lambda: status(user, key)["status"] == "USED")
    assert sql(f"SELECT used_at<expired_at FROM issued_coupon WHERE id={owned}") == "1"
    locked = mint(user)
    lock_name = "verify_" + uuid.uuid4().hex
    stmt = (
        f"START TRANSACTION; SELECT id FROM issued_coupon WHERE id={locked} FOR UPDATE; "
        f"SELECT GET_LOCK('{lock_name}',0); DO SLEEP(10); ROLLBACK;"
    )
    with subprocess.Popen(
        [
            "docker",
            "compose",
            "-p",
            PROJECT,
            "exec",
            "-T",
            "mysql",
            "sh",
            "-c",
            'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -u "$MYSQL_USER" "$MYSQL_DATABASE"',
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        env=ENV,
        cwd=ROOT,
        text=True,
    ) as holder:
        holder.stdin.write(stmt)
        holder.stdin.close()
        until(lambda: sql(f"SELECT IS_USED_LOCK('{lock_name}') IS NOT NULL") == "1")
        contender = uuid.uuid4().hex
        submit(locked, user, use_body(contender))
        until(lambda: status(user, contender).get("reason") == "COUPON_BUSY", 8)
        assert holder.poll() is None
    assert sql(f"SELECT status FROM issued_coupon WHERE id={locked}") == "ISSUED"
    print(
        "PASS original Kafka time across expiry, fail-fast row lock without later auto-use",
        flush=True,
    )


def dead_letter():
    event = campaign(1)
    # A campaign-specific invariant error while the database is otherwise healthy.
    sql(f"UPDATE coupon SET issued_quantity=1 WHERE id={event}")
    user = 7200
    result = api(f"{event}/issue", user, method="POST")
    assert result[0] == 202
    allocation = result[1]["data"]["allocationId"]
    lookup = f"SELECT id FROM recovery_job WHERE event_key='{allocation}'"
    job = int(until(lambda: sql(lookup), 60))
    assert not db_winners(event)
    for expected in [1, 2, 3]:
        # Advance the test fixture's scheduled date; production delays are unchanged.
        sql(f"UPDATE recovery_job SET next_attempt=UTC_TIMESTAMP(3) WHERE id={job}")
        until(
            lambda expected=expected: (
                sql(f"SELECT attempts FROM recovery_job WHERE id={job}")
                == str(expected)
            )
        )
        if expected < 3:
            seconds = int(
                sql(
                    f"SELECT TIMESTAMPDIFF(SECOND,UTC_TIMESTAMP(3),next_attempt) FROM recovery_job WHERE id={job}"
                )
            )
            target = {1: 300, 2: 900}[expected]
            assert target - 20 <= seconds <= target, seconds
    assert sql(f"SELECT state FROM recovery_job WHERE id={job}") == "MANUAL"
    sql(f"UPDATE coupon SET issued_quantity=0 WHERE id={event}")
    sql(
        f"UPDATE recovery_job SET state='WAITING',attempts=0,next_attempt=UTC_TIMESTAMP(3) WHERE id={job} AND state='MANUAL'"
    )
    until(lambda: sql(f"SELECT state FROM recovery_job WHERE id={job}") == "DONE")
    check_final(event, {(user, allocation)}, 0)
    position = sql(
        f"SELECT partition_id,record_offset FROM recovery_job WHERE id={job}"
    ).split()
    until(
        lambda: (
            kafka_offsets("coupon.issue", "earliest")[int(position[0])]
            > int(position[1])
        ),
        75,
    )
    print(
        "PASS per-record DLT, recovery schedule, operator replay, log prefix cleanup",
        flush=True,
    )


def usage_rollback():
    user = 7300
    owned = mint(user)
    key = uuid.uuid4().hex
    # Force the final history INSERT to fail after the state UPDATE in this isolated coupon.
    sql(f"""INSERT INTO coupon_usage_history(issued_coupon_id,user_id,order_id,order_amount,discount_amount,used_at)
        VALUES({owned},{user},111,1000,150,UTC_TIMESTAMP(3))""")
    submit(owned, user, use_body(key))
    job = int(
        until(
            lambda: sql(f"SELECT id FROM recovery_job WHERE event_key='{user}/{key}'"),
            60,
        )
    )
    assert sql(f"SELECT status FROM issued_coupon WHERE id={owned}") == "ISSUED"
    assert status(user, key)["status"] == "PROCESSING"
    sql(
        f"DELETE FROM coupon_usage_history WHERE issued_coupon_id={owned} AND order_id=111; "
        f"UPDATE recovery_job SET next_attempt=UTC_TIMESTAMP(3) WHERE id={job}"
    )
    until(lambda: status(user, key)["status"] == "USED")
    assert (
        sql(f"SELECT order_id FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "9001"
    )
    print(
        "PASS usage history failure rolled back coupon state; same request repaired once",
        flush=True,
    )


def two_orders():
    from concurrent.futures import ThreadPoolExecutor

    user = 7400
    owned = mint(user)
    keys = [uuid.uuid4().hex for _ in range(2)]
    with ThreadPoolExecutor(max_workers=2) as threads:
        tasks = [
            threads.submit(submit, owned, user, use_body(key, order=8100 + i))
            for i, key in enumerate(keys)
        ]
        for task in tasks:
            task.result()
    until(lambda: all(status(user, k)["status"] in ("USED", "REJECTED") for k in keys))
    outcomes = [status(user, k) for k in keys]
    assert sum(r["status"] == "USED" for r in outcomes) == 1, outcomes
    rejected = next(r for r in outcomes if r["status"] == "REJECTED")
    assert rejected["reason"] in ("ALREADY_USED", "COUPON_BUSY")
    assert (
        sql(f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "1"
    )
    print("PASS two concurrent orders redeeming one owned coupon", flush=True)


def issue_boundary():
    # Evaluate the production Lua on a fixed test clock, using isolated keys in test Redis.
    script = (ROOT / "src/main/resources/redis/reserve.lua").read_text()
    clock = "redis.call('TIME')"
    assert script.count(clock) == 1
    for stamp, expected in [
        (999, "PERIOD"),
        (1000, "OK"),
        (1999, "OK"),
        (2000, "PERIOD"),
    ]:
        prefix = "verify:" + uuid.uuid4().hex
        redis(
            "HSET",
            prefix,
            "open",
            "1",
            "start",
            "1000",
            "finish",
            "2000",
            "remaining",
            "1",
        )
        deterministic = script.replace(
            clock, "{" + f"'{stamp // 1000}','{stamp % 1000 * 1000}'" + "}"
        )
        outcome = redis(
            "EVAL",
            deterministic,
            "3",
            prefix,
            prefix + ":w",
            prefix + ":s",
            "1",
            "1",
            uuid.uuid4().hex,
        )
        assert outcome == expected, (stamp, outcome)
    print("PASS Redis Lua period boundaries with controlled clock", flush=True)


def cleanup_gap():
    user = 7500
    owned = mint(user)
    key = uuid.uuid4().hex
    sql(f"""INSERT INTO coupon_usage_history(issued_coupon_id,user_id,order_id,order_amount,discount_amount,used_at)
        VALUES({owned},{user},111,1000,150,UTC_TIMESTAMP(3))""")
    before = kafka_offsets("coupon.use")
    # Hold the DLT-to-MySQL handoff open while the normal group advances beyond the hole.
    with subprocess.Popen(
        [
            "docker",
            "compose",
            "-p",
            PROJECT,
            "exec",
            "-T",
            "mysql",
            "sh",
            "-c",
            'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql --unbuffered -N -B -u "$MYSQL_USER" "$MYSQL_DATABASE"',
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        cwd=ROOT,
        env=ENV,
        text=True,
    ) as holder:
        try:
            holder.stdin.write("LOCK TABLES recovery_job WRITE; SELECT 'READY';\n")
            holder.stdin.flush()
            assert holder.stdout.readline().strip() == "READY"
            submit(owned, user, use_body(key))
            after = kafka_offsets("coupon.use")
            (partition,) = [p for p in after if after[p] == before[p] + 1]
            hole = before[partition]
            # These requests are rejected by business validation but do have committed outcomes.
            for _ in range(32):
                other = uuid.uuid4().hex
                submit(owned, user, use_body(other, amount=1))
                if kafka_offsets("coupon.use")[partition] > hole + 1:
                    break
            proof = f"SELECT COUNT(*) FROM processed_record WHERE topic='coupon.use' AND partition_id={partition}"
            until(lambda: int(sql(proof + f" AND record_offset>{hole}")) > 0)
            assert sql(proof + f" AND record_offset={hole}") == "0"
            until(lambda: kafka_offsets("coupon.use", "earliest")[partition] == hole)
        finally:
            holder.stdin.write("UNLOCK TABLES;\n")
            holder.stdin.close()
    until(lambda: kafka_offsets("coupon.use", "earliest")[partition] > hole + 1)
    job = sql(f"SELECT id FROM recovery_job WHERE event_key='{user}/{key}'")
    assert job
    sql(
        f"DELETE FROM coupon_usage_history WHERE issued_coupon_id={owned} AND order_id=111; "
        f"UPDATE recovery_job SET next_attempt=UTC_TIMESTAMP(3) WHERE id={int(job)}"
    )
    until(lambda: status(user, key)["status"] == "USED")
    print(
        "PASS live Kafka deletion stopped at unconfirmed offset, resumed after DB handoff",
        flush=True,
    )


def restart_all():
    event = campaign(5)
    expected = winners(asyncio.run(burst(event, [1, 2])))
    check_final(event, expected, 3)
    owned = int(
        sql(f"SELECT id FROM issued_coupon WHERE coupon_id={event} AND user_id=1")
    )
    key = uuid.uuid4().hex
    compose("stop", "worker")
    reserved = api(f"{event}/issue", user=3, method="POST")
    assert reserved[0] == 202
    expected.add((3, reserved[1]["data"]["allocationId"]))
    submit(owned, 1, use_body(key))
    assert status(1, key)["status"] == "UNKNOWN"
    compose("down")
    compose("up", "-d", "--no-build")
    until(lambda: api(f"{event}/stock")[0] == 200, 120)
    check_final(event, expected, 2)
    until(lambda: status(1, key)["status"] == "USED")
    submitted = api(f"{event}/issue", user=4, method="POST")
    assert submitted[0] == 202, submitted
    check_final(event, expected | {(4, submitted[1]["data"]["allocationId"])}, 1)
    print(
        "PASS recreation of five containers with original volumes and no stock reset",
        flush=True,
    )


def use_load():
    event = campaign(1000)
    users = range(11001, 12001)
    allocated = winners(asyncio.run(burst(event, users)))
    assert len(allocated) == 1000
    check_final(event, allocated, 0)
    records = sql(f"SELECT user_id,id FROM issued_coupon WHERE coupon_id={event}")
    inputs = {}
    for row in records.splitlines():
        user, owned = map(int, row.split())
        inputs[user] = (owned, uuid.uuid4().hex)
    start = time.perf_counter()
    replies = asyncio.run(burst(event, users, inputs))
    assert all(
        code == 202 and body["data"]["requestId"] == inputs[user][1]
        for user, code, body, _ in replies
    )
    latency = sorted(r[3] for r in replies)[949]
    query = f"""SELECT u.user_id,i.id,u.request_id FROM issued_coupon i
        JOIN use_request u ON u.issued_coupon_id=i.id
        JOIN coupon_usage_history h ON h.issued_coupon_id=i.id AND h.user_id=u.user_id
        WHERE i.coupon_id={event} AND i.status='USED' AND u.state='USED' AND h.discount_amount=2999"""
    expected = {(user, owned, key) for user, (owned, key) in inputs.items()}

    def complete():
        current = {
            (int(user), int(owned), key)
            for user, owned, key in (row.split() for row in sql(query).splitlines())
        }
        return current == expected

    until(complete)
    print(
        f"PASS 1000 concurrent redemptions: 1000 receipts and histories, p95 {latency:.0f} ms, final observed {time.perf_counter() - start:.2f}s",
        flush=True,
    )


def use_offset_replay():
    user = 7600
    owned = mint(user)
    key = uuid.uuid4().hex
    compose("stop", "worker")
    try:
        submit(owned, user, use_body(key))
    finally:
        compose("start", "worker")
    until(lambda: status(user, key)["status"] == "USED")
    original = status(user, key)
    partition, offset = map(
        int,
        sql(
            f"SELECT source_partition,source_offset FROM use_request WHERE user_id={user} AND request_id='{key}'"
        ).split(),
    )
    compose("stop", "worker")
    try:
        assert kafka_offsets("coupon.use", "earliest")[partition] <= offset
        # Recreate the durable state of a missing consumer commit after the DB commit.
        reset_result = compose(
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "localhost:29092",
            "--group",
            "coupon-redemption",
            "--topic",
            f"coupon.use:{partition}",
            "--reset-offsets",
            "--to-offset",
            str(offset),
            "--execute",
        )
        assert re.search(
            rf"coupon-redemption\s+coupon\.use\s+{partition}\s+{offset}\b", reset_result
        ), reset_result
    finally:
        compose("start", "worker")
    until(lambda: kafka_offsets("coupon.use", "earliest")[partition] > offset)
    assert status(user, key) == original
    assert (
        sql(f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "1"
    )
    print(
        "PASS replay from original Kafka offset after committed MySQL use", flush=True
    )


def broker_outage():
    user = 7700
    owned = mint(user)
    event = campaign(1)
    key = uuid.uuid4().hex
    compose("stop", "kafka")
    try:
        accepted = api(f"{event}/issue", user, method="POST")
        assert accepted[0] == 202, accepted
        allocation = accepted[1]["data"]["allocationId"]
        pending = api(f"{event}/issue-status", user)
        assert pending == (
            200,
            {
                "success": True,
                "data": {"allocationId": allocation, "status": "PROCESSING"},
                "message": None,
            },
        )
        assert all(
            row["couponId"] != event for row in api(f"users/{user}", user)[1]["data"]
        )
        assert api(f"{owned}/use", user, use_body(key), "POST")[0] == 503
        assert status(user, key)["status"] == "UNKNOWN"
    finally:
        compose("start", "kafka")
    check_final(event, {(user, allocation)}, 0)
    submit(owned, user, use_body(key))
    until(lambda: status(user, key)["status"] == "USED")
    assert (
        sql(f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "1"
    )
    print(
        "PASS broker outage: reserved issuance recovered; unacknowledged use retried with the same request",
        flush=True,
    )


def remembered_cleanup():
    user = 7800
    owned = mint(user)
    key = uuid.uuid4().hex
    compose("stop", "worker")
    try:
        submit(owned, user, use_body(key))
    finally:
        compose("start", "worker")
    until(lambda: status(user, key)["status"] == "USED")
    compose("stop", "worker")
    try:
        partition, offset = map(
            int,
            sql(
                f"SELECT source_partition,source_offset FROM use_request WHERE user_id={user} AND request_id='{key}'"
            ).split(),
        )
        start = kafka_offsets("coupon.use", "earliest")[partition]
        assert start <= offset
        # Model the persisted MySQL state after cleanup, with older records visible on the broker.
        # Verify every outstanding receipt before replacing the detailed rows with a checkpoint.
        columns = f"topic='coupon.use' AND partition_id={partition}"
        confirmed = int(
            sql(
                f"SELECT COALESCE(MAX(confirmed_before),0) FROM kafka_cleanup_progress WHERE {columns}"
            )
        )
        begin = max(start, confirmed)
        count = int(
            sql(
                f"SELECT COUNT(*) FROM processed_record WHERE {columns} AND record_offset BETWEEN {begin} AND {offset}"
            )
        )
        assert count == max(0, offset + 1 - begin)
        sql(f"""START TRANSACTION;
            INSERT INTO kafka_cleanup_progress(topic,partition_id,confirmed_before) VALUES('coupon.use',{partition},{offset + 1})
            ON DUPLICATE KEY UPDATE confirmed_before=GREATEST(confirmed_before,{offset + 1});
            DELETE FROM processed_record WHERE {columns} AND record_offset<={offset};
            COMMIT;""")
    finally:
        compose("start", "worker")
    until(lambda: kafka_offsets("coupon.use", "earliest")[partition] > offset)
    assert (
        sql(f"SELECT COUNT(*) FROM coupon_usage_history WHERE issued_coupon_id={owned}")
        == "1"
    )
    print(
        "PASS Kafka cleanup resumed from durable MySQL checkpoint with old records visible",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    tests = {
        "concurrency": concurrency,
        "contracts": stock_contracts,
        "redis": redis_restart,
        "use": redemption,
        "mysql": database_outage,
        "ack": lost_ack,
        "expiry-lock": expiry_and_lock,
        "dlt": dead_letter,
        "use-rollback": usage_rollback,
        "two-orders": two_orders,
        "period": issue_boundary,
        "cleanup-gap": cleanup_gap,
        "restart": restart_all,
        "use-load": use_load,
        "use-replay": use_offset_replay,
        "kafka": broker_outage,
        "cleanup-restart": remembered_cleanup,
    }
    parser.add_argument("scenarios", nargs="*", help=", ".join(tests))
    args = parser.parse_args()
    if not re.fullmatch(r"coupon-it-[a-z0-9-]+", PROJECT):
        parser.error("use a dedicated coupon-it-* Compose project")
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(
        resource.RLIMIT_NOFILE,
        (max(soft, min(4096, hard)) if hard > 0 else max(soft, 4096), hard),
    )
    until(lambda: api("1/stock")[0] == 200, 120)
    for name in args.scenarios or tests:
        if name not in tests:
            parser.error(f"unknown scenario {name}")
        tests[name]()


if __name__ == "__main__":
    main()
